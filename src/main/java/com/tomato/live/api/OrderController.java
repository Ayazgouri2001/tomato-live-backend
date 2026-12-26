package com.tomato.live.api;

import com.tomato.live.config.AppProperties;
import com.tomato.live.core.ActorPrincipal;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.AuthFilter;
import com.tomato.live.core.RateLimitFilter;
import com.tomato.live.dto.ApiDtos.CreateOrderRequest;
import com.tomato.live.dto.ApiDtos.OrderResponse;
import com.tomato.live.dto.ApiDtos.UpdateOrderStatusRequest;
import com.tomato.live.model.OrderEventEntity;
import com.tomato.live.model.Role;
import com.tomato.live.repo.OrderEventRepository;
import com.tomato.live.service.OrderService;
import com.tomato.live.service.RealtimeService;
import com.tomato.live.store.LocationStore;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@Tag(name = "orders")
public class OrderController {
    private final OrderService orderService;
    private final RealtimeService realtime;
    private final LocationStore locationStore;
    private final OrderEventRepository eventRepo;
    private final AppProperties props;
    private final TransactionTemplate txSnapshot;
    private final TransactionTemplate txRead;

    public OrderController(OrderService orderService, RealtimeService realtime,
                           LocationStore locationStore, OrderEventRepository eventRepo,
                           AppProperties props, PlatformTransactionManager txManager) {
        this.orderService = orderService;
        this.realtime = realtime;
        this.locationStore = locationStore;
        this.eventRepo = eventRepo;
        this.props = props;
        this.txSnapshot = new TransactionTemplate(txManager);
        this.txSnapshot.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txSnapshot.setReadOnly(true);
        this.txSnapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.txRead = new TransactionTemplate(txManager);
        this.txRead.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead.setReadOnly(true);
    }

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @Valid @RequestBody CreateOrderRequest req,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            HttpServletRequest httpReq
    ) {
        ActorPrincipal principal = AuthFilter.requirePrincipal(httpReq);
        if (principal.role() != Role.CUSTOMER && principal.role() != Role.ADMIN) {
            throw new ApiException("FORBIDDEN", "Only customers or admins can create orders", HttpStatus.FORBIDDEN);
        }
        OrderService.CreateResult result = orderService.createOrder(principal.actorId(), req, idempotencyKey);
        if (!result.created()) {
            return ResponseEntity.ok()
                    .header("X-Idempotent-Replay", "true")
                    .body(result.order());
        }
        return ResponseEntity.status(HttpStatus.CREATED).body(result.order());
    }

    @GetMapping("/{orderId}")
    public OrderResponse getOrder(@PathVariable String orderId, HttpServletRequest httpReq) {
        return orderService.getOrderLightweight(orderId, AuthFilter.requirePrincipal(httpReq));
    }

    @GetMapping("/{orderId}/history")
    public Map<String, Object> getOrderHistory(
            @PathVariable String orderId,
            @RequestParam(value = "after_id", defaultValue = "0") long afterId,
            @RequestParam(value = "limit", defaultValue = "50") int limit,
            HttpServletRequest httpReq
    ) {
        return orderService.getOrderHistory(orderId, AuthFilter.requirePrincipal(httpReq), afterId, limit);
    }

    @PostMapping("/{orderId}/status")
    public OrderResponse updateStatus(
            @PathVariable String orderId,
            @Valid @RequestBody UpdateOrderStatusRequest req,
            HttpServletRequest httpReq
    ) {
        return orderService.transitionStatus(orderId, req.status(), AuthFilter.requirePrincipal(httpReq), req.reason());
    }

    @GetMapping(value = "/{orderId}/track", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter trackOrder(@PathVariable String orderId,
                                 @RequestHeader(value = "Last-Event-ID", required = false) String lastEventId,
                                 HttpServletRequest httpReq) {
        ActorPrincipal principal = AuthFilter.requirePrincipal(httpReq);
        // Lightweight auth check BEFORE opening buffering session
        orderService.getOrderLightweight(orderId, principal);

        // Register buffering session BEFORE reading snapshot/replay from DB (prevents missed live events)
        RealtimeService.SubscriberSession session = realtime.openBufferingSession(orderId);
        // Attach per-connection SSE lease (renewed on heartbeat, released on completion/timeout/error)
        Object leaseAttr = httpReq.getAttribute(RateLimitFilter.SSE_LEASE_ATTR);
        if (leaseAttr instanceof RateLimitFilter.SseLease lease) {
            session.attachLease(lease);
        }

        try {
            // Read authoritative snapshot AND its matching latest event cursor INSIDE ONE consistent REPEATABLE_READ tx
            Map<String, Object> snapshot = txSnapshot.execute(status -> {
                OrderResponse order = orderService.getOrderLightweight(orderId, principal);
                Map<String, Object> snap = new LinkedHashMap<>();
                snap.put("status", order.status());
                snap.put("rider_id", order.riderId());
                snap.put("eta_seconds", order.etaSeconds());
                snap.put("payment_status", order.paymentStatus());
                if (order.riderId() != null) {
                    locationStore.get(order.riderId()).ifPresent(loc -> snap.put("rider_location", Map.of(
                            "lat", loc.lat(),
                            "lng", loc.lng(),
                            "online", loc.isOnline(System.currentTimeMillis(), props.getRiderOfflineSeconds())
                    )));
                }
                eventRepo.findFirstByOrderIdOrderByIdDesc(orderId)
                        .map(OrderEventEntity::getId)
                        .ifPresent(id -> snap.put("last_event_id", id));
                return snap;
            });
            long snapshotEpochMs = System.currentTimeMillis();
            Long snapshotCursorId = snapshot != null && snapshot.get("last_event_id") instanceof Long l ? l : null;

            // Stream replay ONLY up to snapshotCursorId in short per-batch read tx, capped at MAX_REPLAY_EVENTS
            final int MAX_REPLAY_EVENTS = 500;
            int replayedCount = 0;
            boolean resyncRequired = false;
            Long lastDeliveredId = null;
            if (lastEventId != null && !lastEventId.isBlank()) {
                try {
                    long cursor = Long.parseLong(lastEventId.trim());
                    if (cursor < 0) {
                        resyncRequired = true;
                    } else {
                        while (!session.isOverflowed() && replayedCount < MAX_REPLAY_EVENTS) {
                            final long batchCursor = cursor;
                            List<OrderEventEntity> batch = txRead.execute(status ->
                                    eventRepo.findTop100ByOrderIdAndIdGreaterThanOrderByIdAsc(orderId, batchCursor));
                            if (batch == null || batch.isEmpty()) break;
                            boolean reachedSnapshot = false;
                            for (OrderEventEntity ev : batch) {
                                if (session.isOverflowed()) break;
                                if (snapshotCursorId != null && ev.getId() > snapshotCursorId) {
                                    reachedSnapshot = true;
                                    break;
                                }
                                if (replayedCount >= MAX_REPLAY_EVENTS) {
                                    resyncRequired = true;
                                    break;
                                }
                                Map<String, Object> m = new LinkedHashMap<>();
                                m.put("event_id", ev.getId());
                                m.put("from_status", ev.getFromStatus());
                                m.put("to_status", ev.getToStatus());
                                m.put("reason", ev.getReason());
                                m.put("created_at", ev.getCreatedAtEpochMs() / 1000.0);
                                realtime.sendReplayEvent(orderId, session, m, String.valueOf(ev.getId()));
                                cursor = ev.getId();
                                lastDeliveredId = ev.getId();
                                replayedCount++;
                            }
                            if (reachedSnapshot || resyncRequired || batch.size() < 100) break;
                        }
                        if (replayedCount >= MAX_REPLAY_EVENTS && snapshotCursorId != null
                                && (lastDeliveredId == null || lastDeliveredId < snapshotCursorId)) {
                            resyncRequired = true;
                        }
                    }
                } catch (NumberFormatException ignored) {
                    // Malformed Last-Event-ID falls back to delivering the current snapshot
                    resyncRequired = true;
                }
            }
            if (resyncRequired && snapshot != null) {
                snapshot.put("resync_required", true);
            }

            if (session.isOverflowed()) {
                realtime.closeSession(orderId, session);
                return session.emitter();
            }

            if (lastDeliveredId != null && (snapshotCursorId == null || lastDeliveredId < snapshotCursorId)) {
                snapshot.put("last_event_id", lastDeliveredId);
            }
            return realtime.finishReplayAndDrain(orderId, session, snapshot, snapshotEpochMs);
        } catch (Exception e) {
            realtime.closeSession(orderId, session);
            if (leaseAttr instanceof RateLimitFilter.SseLease lease) {
                lease.release();
            }
            throw e;
        }
    }
}
