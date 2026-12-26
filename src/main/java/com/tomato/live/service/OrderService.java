package com.tomato.live.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.core.ActorPrincipal;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.GeoUtils;
import com.tomato.live.core.MetricsService;
import com.tomato.live.dto.ApiDtos.CreateOrderRequest;
import com.tomato.live.dto.ApiDtos.OrderEventDto;
import com.tomato.live.dto.ApiDtos.OrderResponse;
import com.tomato.live.model.*;
import com.tomato.live.repo.*;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

@Service
public class OrderService {
    public record CreateResult(OrderResponse order, boolean created) {}

    private static final BigDecimal TOTAL_TOLERANCE = new BigDecimal("0.01");
    private static final BigDecimal MAX_ORDER_TOTAL = new BigDecimal("500000.00");

    private final OrderRepository orderRepo;
    private final ActorRepository actorRepo;
    private final OrderEventRepository eventRepo;
    private final IdempotencyKeyRepository idemRepo;
    private final DispatchOfferRepository offerRepo;
    private final RefundJobRepository refundRepo;
    private final DispatchQueue dispatchQueue;
    private final RealtimeService realtime;
    private final OrderMapper mapper;
    private final ObjectMapper json;
    private final MetricsService metrics;
    private final TransactionTemplate txNew;
    private final TransactionTemplate txRead;

    public OrderService(
            OrderRepository orderRepo,
            ActorRepository actorRepo,
            OrderEventRepository eventRepo,
            IdempotencyKeyRepository idemRepo,
            DispatchOfferRepository offerRepo,
            RefundJobRepository refundRepo,
            DispatchQueue dispatchQueue,
            RealtimeService realtime,
            OrderMapper mapper,
            ObjectMapper json,
            MetricsService metrics,
            PlatformTransactionManager txManager
    ) {
        this.orderRepo = orderRepo;
        this.actorRepo = actorRepo;
        this.eventRepo = eventRepo;
        this.idemRepo = idemRepo;
        this.offerRepo = offerRepo;
        this.refundRepo = refundRepo;
        this.dispatchQueue = dispatchQueue;
        this.realtime = realtime;
        this.mapper = mapper;
        this.json = json;
        this.metrics = metrics;
        this.txNew = new TransactionTemplate(txManager);
        this.txNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead = new TransactionTemplate(txManager);
        this.txRead.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead.setReadOnly(true);
    }

    public CreateResult createOrder(String customerId, CreateOrderRequest req, String idempotencyKey) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new ApiException("MISSING_IDEMPOTENCY_KEY",
                    "Idempotency-Key header is required", HttpStatus.BAD_REQUEST);
        }
        String key = idempotencyKey.trim();
        if (key.length() > 255) {
            throw new ApiException("VALIDATION_ERROR",
                    "Idempotency-Key must not exceed 255 characters", HttpStatus.BAD_REQUEST);
        }

        // BigDecimal authoritative server-side item total calculation
        BigDecimal computed = BigDecimal.ZERO;
        for (var item : req.items()) {
            if (item.price() == null || item.price().compareTo(BigDecimal.ZERO) <= 0) {
                throw new ApiException("INVALID_ITEM_PRICE", "Item price must be positive", HttpStatus.BAD_REQUEST);
            }
            if (item.price().scale() > 2) {
                throw new ApiException("INVALID_ITEM_PRICE", "Item price must have at most 2 decimal places", HttpStatus.BAD_REQUEST);
            }
            BigDecimal price = item.price().setScale(2, RoundingMode.HALF_UP);
            computed = computed.add(price.multiply(BigDecimal.valueOf(item.quantity())));
        }
        computed = computed.setScale(2, RoundingMode.HALF_UP);
        if (computed.compareTo(BigDecimal.ZERO) <= 0 || computed.compareTo(MAX_ORDER_TOTAL) > 0) {
            throw new ApiException("INVALID_ORDER_TOTAL",
                    "Order total must be between 0.01 and " + MAX_ORDER_TOTAL.toPlainString(), HttpStatus.BAD_REQUEST);
        }

        if (req.total() != null) {
            if (req.total().compareTo(BigDecimal.ZERO) <= 0 || req.total().scale() > 2) {
                throw new ApiException("INVALID_ORDER_TOTAL",
                        "Submitted order total must be positive with at most 2 decimal places", HttpStatus.BAD_REQUEST);
            }
            BigDecimal submitted = req.total().setScale(2, RoundingMode.HALF_UP);
            if (submitted.subtract(computed).abs().compareTo(TOTAL_TOLERANCE) > 0) {
                throw new ApiException("ORDER_TOTAL_MISMATCH",
                        String.format("Submitted order total (%s) does not match computed item total (%s)",
                                submitted.toPlainString(), computed.toPlainString()),
                        HttpStatus.BAD_REQUEST,
                        Map.of("expected_total", computed.doubleValue(), "submitted_total", submitted.doubleValue()));
            }
        }
        final BigDecimal total = computed;

        String itemsJson;
        String payloadHash;
        try {
            itemsJson = json.writeValueAsString(req.items());
            String pickupKey = req.pickup() != null ? req.pickup().lat() + "," + req.pickup().lng() : "";
            String dropoffKey = req.dropoff() != null ? req.dropoff().lat() + "," + req.dropoff().lng() : "";
            String notesKey = req.notes() != null ? req.notes().trim() : "";
            String canonical = customerId + "|" + req.restaurantId() + "|" + itemsJson + "|" + total.toPlainString()
                    + "|" + pickupKey + "|" + dropoffKey + "|" + notesKey;
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            payloadHash = HexFormat.of().formatHex(md.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize order", e);
        }

        CreateResult existingResult = lookupIdempotentOrder(key, payloadHash);
        if (existingResult != null) {
            return existingResult;
        }

        try {
            return txNew.execute(status -> persistNewOrder(customerId, req, key, itemsJson, payloadHash, total));
        } catch (DataIntegrityViolationException dup) {
            CreateResult recovered = lookupIdempotentOrder(key, payloadHash);
            if (recovered != null) {
                return recovered;
            }
            throw dup;
        }
    }

    private CreateResult lookupIdempotentOrder(String key, String payloadHash) {
        return txRead.execute(status -> {
            Optional<IdempotencyKeyEntity> existing = idemRepo.findById(key);
            if (existing.isEmpty()) return null;
            if (!existing.get().getPayloadHash().equals(payloadHash)) {
                throw new ApiException("IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key was already used with a different payload", HttpStatus.CONFLICT);
            }
            OrderEntity prev = orderRepo.findById(existing.get().getOrderId())
                    .orElseThrow(() -> new ApiException("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND));
            return new CreateResult(mapper.toResponse(prev, false), false);
        });
    }

    private CreateResult persistNewOrder(
            String customerId,
            CreateOrderRequest req,
            String key,
            String itemsJson,
            String payloadHash,
            BigDecimal total
    ) {
        // Validate restaurant exists and actually has Role.RESTAURANT
        ActorEntity rest = actorRepo.findById(req.restaurantId())
                .orElseThrow(() -> new ApiException("RESTAURANT_NOT_FOUND",
                        "Restaurant not found: " + req.restaurantId(), HttpStatus.NOT_FOUND));
        if (rest.getRole() != Role.RESTAURANT) {
            throw new ApiException("INVALID_RESTAURANT",
                    "Specified actor is not a restaurant account: " + req.restaurantId(), HttpStatus.BAD_REQUEST);
        }

        Double pLat = req.pickup() != null ? req.pickup().lat() : rest.getLat();
        Double pLng = req.pickup() != null ? req.pickup().lng() : rest.getLng();
        Double dLat = req.dropoff() != null ? req.dropoff().lat() : null;
        Double dLng = req.dropoff() != null ? req.dropoff().lng() : null;

        Integer eta = null;
        if (pLat != null && pLng != null && dLat != null && dLng != null) {
            double dist = GeoUtils.haversineKm(pLat, pLng, dLat, dLng);
            eta = GeoUtils.estimateEtaSeconds(dist, 24.0, 900, 1.0);
        }

        long now = System.currentTimeMillis();
        String orderId = "ord_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);

        IdempotencyKeyEntity idem = new IdempotencyKeyEntity();
        idem.setIdemKey(key);
        idem.setActorId(customerId);
        idem.setPayloadHash(payloadHash);
        idem.setOrderId(orderId);
        idem.setCreatedAtEpochMs(now);
        idemRepo.saveAndFlush(idem);

        OrderEntity order = new OrderEntity();
        order.setId(orderId);
        order.setCustomerId(customerId);
        order.setRestaurantId(req.restaurantId());
        order.setStatus(OrderStatus.PLACED);
        order.setPaymentStatus(PaymentStatus.PENDING);
        order.setTotalDecimal(total);
        order.setItemsJson(itemsJson);
        order.setPickupLat(pLat);
        order.setPickupLng(pLng);
        order.setDropoffLat(dLat);
        order.setDropoffLng(dLng);
        order.setEtaSeconds(eta);
        order.setSurgeMultiplier(1.0);
        order.setNotes(req.notes());
        order.setCreatedAtEpochMs(now);
        order.setUpdatedAtEpochMs(now);
        order.setStatusUpdatedAtEpochMs(now);
        orderRepo.save(order);

        metrics.ordersCreated.incrementAndGet();
        OrderEventEntity createdEvt = recordEvent(orderId, null, OrderStatus.PLACED.name(), customerId, "customer", "Order created", now);
        realtime.publishAfterCommit(orderId, "order.status", Map.of(
                "status", OrderStatus.PLACED.name(),
                "eta_seconds", eta != null ? eta : 0
        ), createdEvt.getId() != null ? String.valueOf(createdEvt.getId()) : null);
        return new CreateResult(mapper.toResponse(order, false), true);
    }

    @Transactional
    public OrderResponse transitionStatus(String orderId, String targetStr, ActorPrincipal actor, String reason) {
        OrderStatus target;
        try {
            target = OrderStatus.valueOf(targetStr.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new ApiException("VALIDATION_ERROR", "Unknown order status: " + targetStr, HttpStatus.UNPROCESSABLE_ENTITY);
        }

        OrderEntity order = orderRepo.findByIdForUpdate(orderId)
                .orElseThrow(() -> new ApiException("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND));

        assertOrderOwnershipForTransition(order, actor, target);

        OrderStatus current = order.getStatus();
        OrderStateMachine.validate(current, target, order.getPaymentStatus(), actor.role());

        long now = System.currentTimeMillis();
        order.setStatus(target);
        order.setUpdatedAtEpochMs(now);
        order.setStatusUpdatedAtEpochMs(now);
        orderRepo.save(order);

        OrderEventEntity transEvt = recordEvent(orderId, current.name(), target.name(),
                actor.actorId(), actor.role().name().toLowerCase(), reason, now);

        if (OrderStateMachine.TERMINAL.contains(target) && order.getRiderId() != null) {
            actorRepo.releaseCapacitySlot(order.getRiderId());
        }
        boolean refundQueued = false;
        if (target == OrderStatus.CANCELLED) {
            offerRepo.cancelPendingOffersForOrder(orderId, now);
            if (order.getPaymentStatus() == PaymentStatus.SUCCEEDED) {
                order.setPaymentStatus(PaymentStatus.REFUND_PENDING);
                orderRepo.save(order);
                if (!refundRepo.existsByOrderId(orderId)) {
                    RefundJobEntity rj = new RefundJobEntity();
                    rj.setOrderId(orderId);
                    rj.setAmount(order.getTotalDecimal());
                    rj.setStatus("PENDING");
                    rj.setReason("Paid order cancelled (" + (reason != null && !reason.isBlank() ? reason : "no reason") + ")");
                    rj.setCreatedAtEpochMs(now);
                    rj.setUpdatedAtEpochMs(now);
                    refundRepo.save(rj);
                }
                refundQueued = true;
            }
        }
        if (target == OrderStatus.READY) {
            dispatchQueue.enqueueInCurrentTx(orderId);
        }

        Map<String, Object> evtData = new LinkedHashMap<>();
        evtData.put("status", target.name());
        evtData.put("rider_id", order.getRiderId());
        evtData.put("eta_seconds", order.getEtaSeconds());
        evtData.put("reason", reason);
        evtData.put("payment_status", order.getPaymentStatus().name());
        if (refundQueued) {
            evtData.put("refund_required", true);
        }
        realtime.publishAfterCommit(orderId, "order.status", evtData,
                transEvt.getId() != null ? String.valueOf(transEvt.getId()) : null);

        return mapper.toResponse(order, false);
    }

    /** Default lightweight order read (no full event history scan). */
    @Transactional(readOnly = true)
    public OrderResponse getOrder(String orderId, ActorPrincipal actor) {
        return getOrderLightweight(orderId, actor);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrderLightweight(String orderId, ActorPrincipal actor) {
        OrderEntity order = orderRepo.findById(orderId)
                .orElseThrow(() -> new ApiException("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND));
        assertReadAccess(order, actor);
        return mapper.toResponse(order, false);
    }

    /** Paginated order history endpoint backing GET /api/orders/{orderId}/history. */
    @Transactional(readOnly = true)
    public Map<String, Object> getOrderHistory(String orderId, ActorPrincipal actor, long afterId, int limit) {
        OrderEntity order = orderRepo.findById(orderId)
                .orElseThrow(() -> new ApiException("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND));
        assertReadAccess(order, actor);
        int boundedLimit = Math.max(1, Math.min(limit, 100));
        // Fetch limit + 1 records so has_more is exact even when limit=100
        List<OrderEventEntity> rows = eventRepo.findByOrderIdAndIdGreaterThanOrderByIdAsc(
                orderId, afterId, org.springframework.data.domain.PageRequest.of(0, boundedLimit + 1));
        boolean hasMore = rows.size() > boundedLimit;
        List<OrderEventEntity> page = hasMore ? rows.subList(0, boundedLimit) : rows;
        long nextCursor = page.isEmpty() ? afterId : page.get(page.size() - 1).getId();
        List<OrderEventDto> events = page.stream()
                .map(e -> new OrderEventDto(
                        e.getFromStatus(), e.getToStatus(), e.getActorId(),
                        e.getActorRole(), e.getReason(), e.getCreatedAtEpochMs() / 1000.0))
                .toList();
        return Map.of(
                "order_id", orderId,
                "events", events,
                "next_cursor", nextCursor,
                "has_more", hasMore
        );
    }

    private void assertReadAccess(OrderEntity order, ActorPrincipal actor) {
        if (actor.role() == Role.ADMIN) return;
        if (actor.role() == Role.CUSTOMER && !order.getCustomerId().equals(actor.actorId())) {
            throw new ApiException("FORBIDDEN", "Cannot view another customer's order", HttpStatus.FORBIDDEN);
        }
        if (actor.role() == Role.RESTAURANT && !order.getRestaurantId().equals(actor.actorId())) {
            throw new ApiException("FORBIDDEN", "Cannot view another restaurant's order", HttpStatus.FORBIDDEN);
        }
        if (actor.role() == Role.RIDER) {
            boolean assigned = actor.actorId().equals(order.getRiderId());
            boolean hasActiveOffer = offerRepo.existsByOrderIdAndRiderIdAndStatusAndExpiresAtEpochMsGreaterThan(
                    order.getId(), actor.actorId(), OfferStatus.PENDING, System.currentTimeMillis());
            if (!assigned && !hasActiveOffer) {
                throw new ApiException("FORBIDDEN", "Riders may only view assigned or offered orders", HttpStatus.FORBIDDEN);
            }
        }
    }

    private void assertOrderOwnershipForTransition(OrderEntity order, ActorPrincipal actor, OrderStatus target) {
        if (actor.role() == Role.ADMIN) return;
        if (actor.role() == Role.CUSTOMER && !order.getCustomerId().equals(actor.actorId())) {
            throw new ApiException("FORBIDDEN", "Cannot modify another customer's order", HttpStatus.FORBIDDEN);
        }
        if (actor.role() == Role.RESTAURANT && !order.getRestaurantId().equals(actor.actorId())) {
            throw new ApiException("FORBIDDEN", "Restaurant does not own this order", HttpStatus.FORBIDDEN);
        }
        if ((target == OrderStatus.PICKED_UP || target == OrderStatus.DELIVERED)
                && actor.role() == Role.RIDER
                && !actor.actorId().equals(order.getRiderId())) {
            throw new ApiException("FORBIDDEN",
                    "Only the assigned rider can mark this order picked up or delivered", HttpStatus.FORBIDDEN);
        }
    }

    @Transactional
    public void onRiderLocationUpdate(String riderId, double lat, double lng, Double speedKmh) {
        double speed = (speedKmh != null && speedKmh >= 5.0) ? speedKmh : 24.0;
        long now = System.currentTimeMillis();
        List<OrderEntity> active = orderRepo.findByRiderIdAndStatusIn(
                riderId, List.of(OrderStatus.READY, OrderStatus.PICKED_UP));
        for (OrderEntity o : active) {
            double distKm = 0.0;
            if (o.getStatus() == OrderStatus.READY && o.getPickupLat() != null && o.getPickupLng() != null) {
                distKm += GeoUtils.haversineKm(lat, lng, o.getPickupLat(), o.getPickupLng());
                if (o.getDropoffLat() != null && o.getDropoffLng() != null) {
                    distKm += GeoUtils.haversineKm(o.getPickupLat(), o.getPickupLng(), o.getDropoffLat(), o.getDropoffLng());
                }
            } else if (o.getDropoffLat() != null && o.getDropoffLng() != null) {
                distKm += GeoUtils.haversineKm(lat, lng, o.getDropoffLat(), o.getDropoffLng());
            }
            int eta = GeoUtils.estimateEtaSeconds(distKm, speed, 0, o.getSurgeMultiplier());
            // Atomic JPQL update avoids @Version optimistic-lock conflicts with concurrent status updates
            orderRepo.updateLocationEta(o.getId(), riderId, eta, now);

            realtime.publishAfterCommit(o.getId(), "order.location", Map.of(
                    "rider_id", riderId,
                    "lat", lat,
                    "lng", lng,
                    "distance_remaining_km", GeoUtils.round(distKm, 3),
                    "eta_seconds", eta
            ));
        }
    }

    private OrderEventEntity recordEvent(String orderId, String from, String to, String actorId, String role, String reason, long now) {
        OrderEventEntity ev = new OrderEventEntity();
        ev.setOrderId(orderId);
        ev.setFromStatus(from);
        ev.setToStatus(to);
        ev.setActorId(actorId);
        ev.setActorRole(role);
        ev.setReason(reason);
        ev.setCreatedAtEpochMs(now);
        return eventRepo.save(ev);
    }
}
