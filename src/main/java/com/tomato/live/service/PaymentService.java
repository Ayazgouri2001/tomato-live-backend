package com.tomato.live.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.config.AppProperties;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.MetricsService;
import com.tomato.live.model.*;
import com.tomato.live.repo.OrderEventRepository;
import com.tomato.live.repo.OrderRepository;
import com.tomato.live.repo.RefundJobRepository;
import com.tomato.live.repo.WebhookEventRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;

/**
 * M6: Hardened signed payment webhook processor (v21):
 * - Constant-time HMAC-SHA256 verification + overflow-safe timestamp replay window.
 * - Stores SHA-256 payload_hash on webhook_events; duplicate eventId with mismatched
 *   payload_hash, order_id, or event_type returns 409 Conflict.
 * - Strict payment state machine:
 *   * Never regresses SUCCEEDED -> FAILED.
 *   * Late payment.succeeded on CANCELLED order flags refund/reconciliation without mutating order status.
 *   * Delivered orders are never mutated by late payment webhooks.
 * - BigDecimal monetary comparisons (scale 2, tolerance 0.01).
 */
@Service
public class PaymentService {
    private static final Set<String> SUPPORTED_EVENTS = Set.of("payment.succeeded", "payment.failed");
    private static final BigDecimal AMOUNT_TOLERANCE = new BigDecimal("0.01");
    private static final BigDecimal MAX_AMOUNT = new BigDecimal("500000.00");

    private final AppProperties props;
    private final OrderRepository orderRepo;
    private final OrderEventRepository eventRepo;
    private final WebhookEventRepository webhookRepo;
    private final RefundJobRepository refundRepo;
    private final RealtimeService realtime;
    private final MetricsService metrics;
    private final ObjectMapper mapper;
    private final TransactionTemplate txNew;
    private final TransactionTemplate txRead;

    public PaymentService(
            AppProperties props,
            OrderRepository orderRepo,
            OrderEventRepository eventRepo,
            WebhookEventRepository webhookRepo,
            RefundJobRepository refundRepo,
            RealtimeService realtime,
            MetricsService metrics,
            ObjectMapper mapper,
            PlatformTransactionManager txManager
    ) {
        this.props = props;
        this.orderRepo = orderRepo;
        this.eventRepo = eventRepo;
        this.webhookRepo = webhookRepo;
        this.refundRepo = refundRepo;
        this.realtime = realtime;
        this.metrics = metrics;
        this.mapper = mapper;
        this.txNew = new TransactionTemplate(txManager);
        this.txNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead = new TransactionTemplate(txManager);
        this.txRead.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead.setReadOnly(true);
    }

    public void verifySignature(byte[] rawBody, String signatureHeader) {
        if (signatureHeader == null || signatureHeader.isBlank()) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_SIGNATURE", "Missing X-Signature header", HttpStatus.UNAUTHORIZED);
        }
        Map<String, String> parts = new HashMap<>();
        for (String item : signatureHeader.split(",")) {
            int eq = item.indexOf('=');
            if (eq > 0) {
                parts.put(item.substring(0, eq).trim(), item.substring(eq + 1).trim());
            }
        }
        String rawT = parts.get("t");
        String sigV1 = parts.get("v1");
        if (rawT == null || sigV1 == null) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_SIGNATURE",
                    "X-Signature must be formatted as 't=<unix>,v1=<hex>'", HttpStatus.UNAUTHORIZED);
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(rawT);
        } catch (NumberFormatException e) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_SIGNATURE", "Signature timestamp must be an integer", HttpStatus.UNAUTHORIZED);
        }
        long nowSec = Instant.now().getEpochSecond();
        long tolerance = Math.max(0L, props.getWebhookToleranceSeconds());
        // Overflow-safe bounds check (avoids Math.abs(nowSec - timestamp) overflow)
        if (timestamp <= 0L || timestamp > nowSec + tolerance || timestamp < nowSec - tolerance) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("SIGNATURE_EXPIRED",
                    "Webhook signature timestamp outside allowed tolerance window", HttpStatus.UNAUTHORIZED);
        }
        String expected = computeHmacHex(props.getPaymentWebhookSecret(), timestamp, rawBody);
        if (!MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                sigV1.toLowerCase().getBytes(StandardCharsets.UTF_8))) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_SIGNATURE", "Webhook signature verification failed", HttpStatus.UNAUTHORIZED);
        }
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> handleWebhook(byte[] rawBody, String signatureHeader) {
        verifySignature(rawBody, signatureHeader);

        Map<String, Object> payload;
        try {
            payload = mapper.readValue(rawBody, Map.class);
        } catch (Exception e) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_JSON", "Webhook body is not valid JSON", HttpStatus.BAD_REQUEST);
        }

        String eventId = String.valueOf(payload.getOrDefault("id", "")).trim();
        String eventType = String.valueOf(payload.getOrDefault("type", "")).trim();
        Map<String, Object> data = payload.get("data") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();
        String orderId = String.valueOf(data.getOrDefault("order_id", "")).trim();
        Object rawAmount = data.get("amount");

        if (eventId.isEmpty() || eventType.isEmpty() || orderId.isEmpty()) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("VALIDATION_ERROR",
                    "Webhook payload must include id, type, and data.order_id", HttpStatus.UNPROCESSABLE_ENTITY);
        }

        if (!SUPPORTED_EVENTS.contains(eventType)) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("UNSUPPORTED_EVENT_TYPE",
                    "Unsupported payment webhook event type: " + eventType, HttpStatus.UNPROCESSABLE_ENTITY);
        }

        String payloadHash = sha256Hex(rawBody);
        String rawJson = new String(rawBody, StandardCharsets.UTF_8);

        // Fast pre-check outside mutating transaction
        Optional<WebhookEventEntity> preExisting = txRead.execute(status -> webhookRepo.findById(eventId));
        if (preExisting != null && preExisting.isPresent()) {
            return verifyAndReplay(preExisting.get(), eventType, orderId, payloadHash, rawJson);
        }

        try {
            Map<String, Object> result = txNew.execute(status ->
                    processWebhookLocked(eventId, eventType, orderId, rawAmount, payloadHash, rawJson));
            return result != null ? result : replayResponse(eventId, orderId);
        } catch (DataIntegrityViolationException dup) {
            Optional<WebhookEventEntity> winner = txRead.execute(status -> webhookRepo.findById(eventId));
            if (winner != null && winner.isPresent()) {
                return verifyAndReplay(winner.get(), eventType, orderId, payloadHash, rawJson);
            }
            throw dup;
        }
    }

    private Map<String, Object> verifyAndReplay(
            WebhookEventEntity existing, String eventType, String orderId, String payloadHash, String rawJson) {
        boolean hashMatches = existing.getPayloadHash() != null
                ? MessageDigest.isEqual(
                        existing.getPayloadHash().getBytes(StandardCharsets.UTF_8),
                        payloadHash.getBytes(StandardCharsets.UTF_8))
                : rawJson.equals(existing.getPayloadJson());
        if (!hashMatches
                || !existing.getOrderId().equals(orderId)
                || !existing.getEventType().equals(eventType)) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("WEBHOOK_EVENT_CONFLICT",
                    "Duplicate webhook event ID received with mismatched payload, order_id, or event_type",
                    HttpStatus.CONFLICT);
        }
        return replayResponse(existing.getEventId(), existing.getOrderId());
    }

    private Map<String, Object> processWebhookLocked(
            String eventId,
            String eventType,
            String orderId,
            Object rawAmount,
            String payloadHash,
            String rawJson
    ) {
        // Order-level PESSIMISTIC_WRITE lock serializes simultaneous webhooks on the same order
        OrderEntity order = orderRepo.findByIdForUpdate(orderId)
                .orElseThrow(() -> new ApiException("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND));

        // Re-check duplicate event ID AFTER acquiring the order lock
        Optional<WebhookEventEntity> existing = webhookRepo.findById(eventId);
        if (existing.isPresent()) {
            return verifyAndReplay(existing.get(), eventType, orderId, payloadHash, rawJson);
        }

        BigDecimal webhookAmount = parsePositiveAmount(rawAmount);
        BigDecimal orderTotal = order.getTotalDecimal();
        if (webhookAmount.subtract(orderTotal).abs().compareTo(AMOUNT_TOLERANCE) > 0) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("PAYMENT_AMOUNT_MISMATCH",
                    String.format("Webhook amount (%s) does not match order total (%s)",
                            webhookAmount.toPlainString(), orderTotal.toPlainString()),
                    HttpStatus.BAD_REQUEST,
                    Map.of("expected_total", orderTotal.doubleValue(), "received_amount", webhookAmount.doubleValue()));
        }

        long now = System.currentTimeMillis();
        WebhookEventEntity evt = new WebhookEventEntity();
        evt.setEventId(eventId);
        evt.setEventType(eventType);
        evt.setOrderId(orderId);
        evt.setPayloadHash(payloadHash);
        evt.setPayloadJson(rawJson);
        evt.setProcessedAtEpochMs(now);
        webhookRepo.saveAndFlush(evt);

        String newStatus = order.getStatus().name();
        boolean ignored = false;
        boolean refundRequired = false;

        if ("payment.succeeded".equals(eventType)) {
            if (order.getStatus() == OrderStatus.CANCELLED) {
                // Late success on CANCELLED order: NEVER reactivate order; persist REFUND_PENDING & durable refund outbox
                refundRequired = true;
                order.setPaymentStatus(PaymentStatus.REFUND_PENDING);
                order.setUpdatedAtEpochMs(now);
                orderRepo.save(order);
                if (!refundRepo.existsByOrderId(orderId)) {
                    RefundJobEntity rj = new RefundJobEntity();
                    rj.setOrderId(orderId);
                    rj.setAmount(webhookAmount);
                    rj.setStatus("PENDING");
                    rj.setReason("Late payment.succeeded (" + eventId + ") on CANCELLED order");
                    rj.setCreatedAtEpochMs(now);
                    rj.setUpdatedAtEpochMs(now);
                    refundRepo.save(rj);
                }
                OrderEventEntity oe = new OrderEventEntity();
                oe.setOrderId(orderId);
                oe.setFromStatus(OrderStatus.CANCELLED.name());
                oe.setToStatus(OrderStatus.CANCELLED.name());
                oe.setActorId("payment_webhook");
                oe.setActorRole("admin");
                oe.setReason("PAYMENT_REFUND_REQUIRED: Late payment.succeeded (" + eventId + ", amount "
                        + webhookAmount.toPlainString() + ") received on CANCELLED order");
                oe.setCreatedAtEpochMs(now);
                oe = eventRepo.save(oe);
                realtime.publishAfterCommit(orderId, "order.status", Map.of(
                        "status", newStatus,
                        "payment_status", order.getPaymentStatus().name(),
                        "event_id", eventId,
                        "refund_required", true
                ), oe.getId() != null ? String.valueOf(oe.getId()) : null);
            } else if (order.getStatus() == OrderStatus.DELIVERED) {
                // Terminal delivered order: do not mutate payment or lifecycle status
                ignored = true;
                OrderEventEntity oe = new OrderEventEntity();
                oe.setOrderId(orderId);
                oe.setFromStatus(OrderStatus.DELIVERED.name());
                oe.setToStatus(OrderStatus.DELIVERED.name());
                oe.setActorId("payment_webhook");
                oe.setActorRole("admin");
                oe.setReason("Ignored late payment.succeeded (" + eventId + ") on already DELIVERED order");
                oe.setCreatedAtEpochMs(now);
                eventRepo.save(oe);
            } else {
                order.setPaymentStatus(PaymentStatus.SUCCEEDED);
                order.setUpdatedAtEpochMs(now);

                OrderEventEntity oe = new OrderEventEntity();
                oe.setOrderId(orderId);
                oe.setFromStatus(order.getStatus().name());
                oe.setActorId("payment_webhook");
                oe.setActorRole("admin");
                oe.setCreatedAtEpochMs(now);

                if (props.isAutoAcceptOnPayment() && order.getStatus() == OrderStatus.PLACED) {
                    order.setStatus(OrderStatus.ACCEPTED);
                    order.setStatusUpdatedAtEpochMs(now);
                    newStatus = OrderStatus.ACCEPTED.name();
                    oe.setToStatus(OrderStatus.ACCEPTED.name());
                    oe.setReason("Payment succeeded; auto-accepted (event " + eventId + ", amount " + webhookAmount.toPlainString() + ")");
                } else {
                    oe.setToStatus(order.getStatus().name());
                    oe.setReason("Payment succeeded; awaiting explicit restaurant acceptance (event " + eventId + ", amount " + webhookAmount.toPlainString() + ")");
                }
                orderRepo.save(order);
                oe = eventRepo.save(oe);

                realtime.publishAfterCommit(orderId, "order.status", Map.of(
                        "status", newStatus,
                        "payment_status", "SUCCEEDED",
                        "event_id", eventId,
                        "auto_accepted", props.isAutoAcceptOnPayment()
                ), oe.getId() != null ? String.valueOf(oe.getId()) : null);
            }
        } else {
            // payment.failed strict state machine: NEVER regress SUCCEEDED -> FAILED, never mutate terminal orders
            if (order.getPaymentStatus() == PaymentStatus.SUCCEEDED
                    || order.getStatus() == OrderStatus.DELIVERED
                    || order.getStatus() == OrderStatus.CANCELLED) {
                ignored = true;
                OrderEventEntity oe = new OrderEventEntity();
                oe.setOrderId(orderId);
                oe.setFromStatus(order.getStatus().name());
                oe.setToStatus(order.getStatus().name());
                oe.setActorId("payment_webhook");
                oe.setActorRole("admin");
                oe.setReason("Ignored payment.failed (" + eventId + ") because payment_status="
                        + order.getPaymentStatus().name() + " and order_status=" + order.getStatus().name());
                oe.setCreatedAtEpochMs(now);
                eventRepo.save(oe);
            } else {
                order.setPaymentStatus(PaymentStatus.FAILED);
                order.setUpdatedAtEpochMs(now);
                orderRepo.save(order);

                OrderEventEntity oe = new OrderEventEntity();
                oe.setOrderId(orderId);
                oe.setFromStatus(order.getStatus().name());
                oe.setToStatus(order.getStatus().name());
                oe.setActorId("payment_webhook");
                oe.setActorRole("admin");
                oe.setReason("Payment failed (event " + eventId + ", amount " + webhookAmount.toPlainString() + "); order remains "
                        + order.getStatus().name() + " for payment retry or cancellation");
                oe.setCreatedAtEpochMs(now);
                oe = eventRepo.save(oe);

                realtime.publishAfterCommit(orderId, "order.status", Map.of(
                        "status", newStatus,
                        "payment_status", "FAILED",
                        "event_id", eventId,
                        "retry_allowed", order.getStatus() == OrderStatus.PLACED
                ), oe.getId() != null ? String.valueOf(oe.getId()) : null);
            }
        }

        metrics.webhooksProcessed.incrementAndGet();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("ok", true);
        out.put("idempotent_replay", false);
        out.put("ignored", ignored);
        out.put("refund_required", refundRequired);
        out.put("event_id", eventId);
        out.put("order_id", orderId);
        out.put("order_status", newStatus);
        out.put("payment_status", order.getPaymentStatus().name());
        out.put("retry_allowed", "payment.failed".equals(eventType) && !ignored && order.getStatus() == OrderStatus.PLACED);
        return out;
    }

    private BigDecimal parsePositiveAmount(Object rawAmount) {
        if (!(rawAmount instanceof Number num)) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("PAYMENT_AMOUNT_MISSING",
                    "Webhook data.amount must be a valid number", HttpStatus.BAD_REQUEST);
        }
        double d = num.doubleValue();
        if (!Double.isFinite(d) || d <= 0.0) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_PAYMENT_AMOUNT",
                    "Webhook data.amount must be a finite positive number", HttpStatus.BAD_REQUEST);
        }
        BigDecimal bd = BigDecimal.valueOf(d).setScale(2, RoundingMode.HALF_UP);
        if (bd.compareTo(MAX_AMOUNT) > 0) {
            metrics.webhooksRejected.incrementAndGet();
            throw new ApiException("INVALID_PAYMENT_AMOUNT",
                    "Webhook data.amount exceeds maximum supported order amount", HttpStatus.BAD_REQUEST);
        }
        return bd;
    }

    private Map<String, Object> replayResponse(String eventId, String orderId) {
        Map<String, Object> replay = new LinkedHashMap<>();
        replay.put("ok", true);
        replay.put("idempotent_replay", true);
        replay.put("event_id", eventId);
        replay.put("order_id", orderId);
        return replay;
    }

    public static String sha256Hex(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(data));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 calculation failed", e);
        }
    }

    public static String computeHmacHex(String secret, long timestamp, byte[] rawBody) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            mac.update((timestamp + ".").getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(mac.doFinal(rawBody));
        } catch (Exception e) {
            throw new IllegalStateException("HMAC calculation failed", e);
        }
    }
}
