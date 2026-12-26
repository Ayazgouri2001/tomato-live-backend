package com.tomato.live.service;

import com.tomato.live.config.AppProperties;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.GeoUtils;
import com.tomato.live.core.MetricsService;
import com.tomato.live.dto.ApiDtos.OfferItemDto;
import com.tomato.live.dto.ApiDtos.OrderResponse;
import com.tomato.live.model.*;
import com.tomato.live.repo.ActorRepository;
import com.tomato.live.repo.DispatchOfferRepository;
import com.tomato.live.repo.OrderEventRepository;
import com.tomato.live.repo.OrderRepository;
import com.tomato.live.store.LocationStore;
import com.tomato.live.store.LocationStore.NearbyRider;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * M4: Multi-instance safe DispatchWorker (v21):
 * - Consistent lock ordering (`order -> offer -> rider capacity`) prevents deadlocks with cancellation.
 * - Re-reads fresh System.currentTimeMillis() inside the final acceptance transaction before checking expiry.
 * - On DataIntegrityViolationException in worker loop, verifies an active PENDING offer actually exists
 *   before acking; otherwise releases with exponential backoff.
 * - Bounded sweep queries (Top50/Top100) prevent unbounded DB loads.
 */
@Service
public class DispatchWorker {
    private static final Logger log = LoggerFactory.getLogger(DispatchWorker.class);
    private final AppProperties props;
    private final OrderRepository orderRepo;
    private final ActorRepository actorRepo;
    private final DispatchOfferRepository offerRepo;
    private final OrderEventRepository eventRepo;
    private final LocationStore locationStore;
    private final DispatchQueue queue;
    private final RealtimeService realtime;
    private final OrderMapper orderMapper;
    private final MetricsService metrics;
    private final TransactionTemplate txNew;
    private final TransactionTemplate txRead;

    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "tomato-dispatch-worker");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean running = true;

    public DispatchWorker(
            AppProperties props,
            OrderRepository orderRepo,
            ActorRepository actorRepo,
            DispatchOfferRepository offerRepo,
            OrderEventRepository eventRepo,
            LocationStore locationStore,
            DispatchQueue queue,
            RealtimeService realtime,
            OrderMapper orderMapper,
            MetricsService metrics,
            PlatformTransactionManager txManager
    ) {
        this.props = props;
        this.orderRepo = orderRepo;
        this.actorRepo = actorRepo;
        this.offerRepo = offerRepo;
        this.eventRepo = eventRepo;
        this.locationStore = locationStore;
        this.queue = queue;
        this.realtime = realtime;
        this.orderMapper = orderMapper;
        this.metrics = metrics;
        this.txNew = new TransactionTemplate(txManager);
        this.txNew.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead = new TransactionTemplate(txManager);
        this.txRead.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.txRead.setReadOnly(true);
    }

    @PostConstruct
    public void start() {
        executor.submit(() -> {
            long errorBackoffMs = 250L;
            while (running) {
                try {
                    DispatchQueue.DispatchJob job = queue.poll(200);
                    errorBackoffMs = 250L;
                    if (job != null) {
                        try {
                            processOrderDispatch(job.orderId(), System.currentTimeMillis());
                            queue.ack(job.jobId());
                        } catch (DataIntegrityViolationException dup) {
                            boolean hasActiveOffer = Boolean.TRUE.equals(txRead.execute(status ->
                                    !offerRepo.findByOrderIdAndStatusAndExpiresAtEpochMsGreaterThan(
                                            job.orderId(), OfferStatus.PENDING, System.currentTimeMillis()).isEmpty()));
                            if (hasActiveOffer) {
                                metrics.doubleAssignBlocked.incrementAndGet();
                                queue.ack(job.jobId());
                            } else {
                                log.warn("Dispatch duplicate error without active offer for order {}; releasing job {}",
                                        job.orderId(), job.jobId());
                                queue.release(job.jobId());
                            }
                        } catch (Exception err) {
                            log.error("Dispatch job {} failed for order {}; releasing with backoff: {}",
                                    job.jobId(), job.orderId(), err.getMessage(), err);
                            queue.release(job.jobId());
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception loopErr) {
                    log.error("Dispatch worker poll/DB loop error; backing off {}ms: {}",
                            errorBackoffMs, loopErr.getMessage(), loopErr);
                    try {
                        Thread.sleep(errorBackoffMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    errorBackoffMs = Math.min(5_000L, errorBackoffMs * 2L);
                }
            }
        });
    }

    @PreDestroy
    public void stop() {
        running = false;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Scheduled(fixedDelay = 1000)
    public void sweepLoop() {
        long now = System.currentTimeMillis();
        locationStore.pruneOffline(now);
        queue.requeueStale(30_000L);
        expireStaleOffers(now);
        retryUnassignedReadyOrders(now);
    }

    public Optional<OfferItemDto> processOrderDispatch(String orderId, long nowMs) {
        Optional<OfferItemDto> res = txNew.execute(status -> executeProcessOrderDispatchTx(orderId, nowMs));
        return res != null ? res : Optional.empty();
    }

    private Optional<OfferItemDto> executeProcessOrderDispatchTx(String orderId, long nowMs) {
        OrderEntity order = orderRepo.findByIdForUpdate(orderId).orElse(null);
        long now = System.currentTimeMillis();
        if (order == null || order.getStatus() != OrderStatus.READY || order.getRiderId() != null) {
            return Optional.empty();
        }
        if (!offerRepo.findByOrderIdAndStatusAndExpiresAtEpochMsGreaterThan(orderId, OfferStatus.PENDING, now).isEmpty()) {
            return Optional.empty();
        }

        Set<String> excluded = offerRepo.findByOrderIdAndStatusIn(
                        orderId, List.of(OfferStatus.EXPIRED, OfferStatus.DECLINED))
                .stream().map(DispatchOfferEntity::getRiderId).collect(Collectors.toSet());

        List<String[]> candidateList = new ArrayList<>();
        Double pLat = order.getPickupLat();
        Double pLng = order.getPickupLng();

        if (pLat != null && pLng != null) {
            for (double radius : new double[]{props.getDispatchRadiusKm(), props.getDispatchMaxRadiusKm()}) {
                List<NearbyRider> nearest = locationStore.findNearest(pLat, pLng, radius, excluded, now);
                if (nearest.isEmpty()) continue;
                List<String> ids = nearest.stream().map(nr -> nr.location().riderId()).toList();
                Map<String, ActorEntity> riders = actorRepo.findByIdInAndRole(ids, Role.RIDER).stream()
                        .collect(Collectors.toMap(ActorEntity::getId, a -> a));
                Map<String, Long> pendingCounts = loadPendingOfferCounts(ids, now);
                for (NearbyRider nr : nearest) {
                    ActorEntity meta = riders.get(nr.location().riderId());
                    if (meta == null) continue;
                    long pending = pendingCounts.getOrDefault(meta.getId(), 0L);
                    if (meta.getActiveOrders() + pending < meta.getCapacity()) {
                        candidateList.add(new String[]{meta.getId(), String.valueOf(nr.distanceKm())});
                    }
                }
                if (!candidateList.isEmpty()) break;
            }
        } else {
            List<ActorEntity> fallbackRiders = actorRepo.findByRole(Role.RIDER).stream()
                    .filter(a -> !excluded.contains(a.getId()) && locationStore.isOnline(a.getId(), now))
                    .toList();
            if (!fallbackRiders.isEmpty()) {
                List<String> ids = fallbackRiders.stream().map(ActorEntity::getId).toList();
                Map<String, Long> pendingCounts = loadPendingOfferCounts(ids, now);
                for (ActorEntity meta : fallbackRiders) {
                    long pending = pendingCounts.getOrDefault(meta.getId(), 0L);
                    if (meta.getActiveOrders() + pending < meta.getCapacity()) {
                        candidateList.add(new String[]{meta.getId(), "0.0"});
                    }
                }
            }
        }

        String batchRider = findFeasibleBatchCandidateRider(order);
        if (batchRider != null && !excluded.contains(batchRider)) {
            for (int i = 0; i < candidateList.size(); i++) {
                if (candidateList.get(i)[0].equals(batchRider)) {
                    String[] hit = candidateList.remove(i);
                    candidateList.add(0, hit);
                    break;
                }
            }
        }

        if (candidateList.isEmpty()) return Optional.empty();

        // Reserve pending-offer capacity atomically under rider-level PESSIMISTIC_WRITE lock
        // (consistent lock order: order -> rider, preventing multi-instance over-offering).
        String chosenRiderId = null;
        double chosenDist = 0.0;
        for (String[] cand : candidateList) {
            String cid = cand[0];
            ActorEntity lockedRider = actorRepo.findByIdForUpdate(cid).orElse(null);
            if (lockedRider == null) continue;
            long freshPending = offerRepo.countByRiderIdAndStatusAndExpiresAtEpochMsGreaterThan(
                    cid, OfferStatus.PENDING, now);
            if (lockedRider.getActiveOrders() + freshPending < lockedRider.getCapacity()) {
                chosenRiderId = cid;
                chosenDist = GeoUtils.round(Double.parseDouble(cand[1]), 3);
                break;
            }
        }
        if (chosenRiderId == null) return Optional.empty();

        double surge = props.isEnableSurge()
                ? GeoUtils.computeSurgeMultiplier(
                        orderRepo.countByStatusAndRiderIdIsNull(OrderStatus.READY),
                        locationStore.onlineCount(now))
                : 1.0;

        String offerId = "ofr_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        long expiresAtMs = now + props.getOfferTimeoutSeconds() * 1000L;

        DispatchOfferEntity offer = new DispatchOfferEntity();
        offer.setId(offerId);
        offer.setOrderId(orderId);
        offer.setRiderId(chosenRiderId);
        offer.setActiveOrderKey(orderId);
        offer.setStatus(OfferStatus.PENDING);
        offer.setDistanceKm(chosenDist);
        offer.setSurgeMultiplier(surge);
        offer.setCreatedAtEpochMs(now);
        offer.setExpiresAtEpochMs(expiresAtMs);
        offerRepo.saveAndFlush(offer);

        order.setSurgeMultiplier(surge);
        order.setUpdatedAtEpochMs(now);
        orderRepo.save(order);

        metrics.offersCreated.incrementAndGet();
        OfferItemDto dto = new OfferItemDto(
                offerId, orderId, OfferStatus.PENDING.name(), chosenDist, expiresAtMs / 1000.0, surge);
        realtime.publishAfterCommit(orderId, "dispatch.offered", Map.of(
                "offer_id", offerId,
                "rider_id", chosenRiderId,
                "distance_km", chosenDist,
                "surge_multiplier", surge,
                "expires_at", expiresAtMs / 1000.0
        ));
        return Optional.of(dto);
    }

    public void expireStaleOffers(long nowMs) {
        List<String[]> expired = txNew.execute(status -> {
            List<DispatchOfferEntity> stale =
                    offerRepo.findTop50ByStatusAndExpiresAtEpochMsLessThanEqualOrderByExpiresAtEpochMsAsc(
                            OfferStatus.PENDING, nowMs);
            List<String[]> out = new ArrayList<>();
            for (DispatchOfferEntity o : stale) {
                o.setStatus(OfferStatus.EXPIRED);
                o.setActiveOrderKey(null);
                o.setRespondedAtEpochMs(nowMs);
                offerRepo.saveAndFlush(o);
                metrics.offersExpired.incrementAndGet();
                out.add(new String[]{o.getOrderId(), o.getId()});
            }
            return out;
        });
        if (expired != null) {
            for (String[] pair : expired) {
                realtime.publishAfterCommit(pair[0], "dispatch.offer_expired", Map.of("offer_id", pair[1]));
                queue.enqueue(pair[0]);
            }
        }
    }

    public void retryUnassignedReadyOrders(long nowMs) {
        List<OrderEntity> unassigned =
                orderRepo.findTop50ByStatusAndRiderIdIsNullOrderByCreatedAtEpochMsAsc(OrderStatus.READY);
        if (unassigned.isEmpty()) return;
        List<String> orderIds = unassigned.stream().map(OrderEntity::getId).toList();
        Set<String> withActiveOffer = new HashSet<>(
                offerRepo.findActiveOfferOrderIds(orderIds, OfferStatus.PENDING, nowMs));
        for (OrderEntity o : unassigned) {
            if (!withActiveOffer.contains(o.getId())) {
                queue.enqueue(o.getId());
            }
        }
    }

    public OrderResponse acceptOffer(String riderId, String offerId) {
        // Lightweight lookup to discover orderId for consistent lock ordering (order -> offer -> rider capacity)
        DispatchOfferEntity meta = txRead.execute(status -> offerRepo.findById(offerId).orElse(null));
        if (meta == null) {
            throw new ApiException("OFFER_NOT_FOUND", "Offer not found", HttpStatus.NOT_FOUND);
        }
        if (!meta.getRiderId().equals(riderId)) {
            throw new ApiException("FORBIDDEN", "This offer belongs to another rider", HttpStatus.FORBIDDEN);
        }

        // First check & persist expiry in its own REQUIRES_NEW transaction if already expired
        String expiredOrderId = txNew.execute(status -> {
            long checkNow = System.currentTimeMillis();
            orderRepo.findByIdForUpdate(meta.getOrderId());
            DispatchOfferEntity offer = offerRepo.findById(offerId)
                    .orElseThrow(() -> new ApiException("OFFER_NOT_FOUND", "Offer not found", HttpStatus.NOT_FOUND));
            if (offer.getStatus() != OfferStatus.PENDING) {
                metrics.doubleAssignBlocked.incrementAndGet();
                throw new ApiException("OFFER_NOT_PENDING",
                        "Offer is no longer pending (status: " + offer.getStatus() + ")", HttpStatus.CONFLICT);
            }
            if (offer.getExpiresAtEpochMs() <= checkNow) {
                offer.setStatus(OfferStatus.EXPIRED);
                offer.setActiveOrderKey(null);
                offer.setRespondedAtEpochMs(checkNow);
                offerRepo.saveAndFlush(offer);
                metrics.offersExpired.incrementAndGet();
                realtime.publishAfterCommit(offer.getOrderId(), "dispatch.offer_expired", Map.of("offer_id", offerId));
                return offer.getOrderId();
            }
            return null;
        });

        if (expiredOrderId != null) {
            queue.enqueue(expiredOrderId);
            throw new ApiException("OFFER_EXPIRED",
                    "Offer expired after timeout and moved to the next rider", HttpStatus.CONFLICT);
        }

        // Final acceptance tx re-reads fresh System.currentTimeMillis() and acquires locks in order -> offer -> rider order
        return txNew.execute(status -> executeAcceptOfferTx(riderId, offerId, meta.getOrderId()));
    }

    private OrderResponse executeAcceptOfferTx(String riderId, String offerId, String orderId) {
        // 1. Lock ORDER first (matches OrderService.transitionStatus lock order to prevent deadlocks)
        OrderEntity order = orderRepo.findByIdForUpdate(orderId)
                .orElseThrow(() -> new ApiException("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND));
        if (order.getStatus() != OrderStatus.READY || order.getRiderId() != null) {
            metrics.doubleAssignBlocked.incrementAndGet();
            throw new ApiException("ORDER_ALREADY_ASSIGNED",
                    "Order is no longer available for assignment", HttpStatus.CONFLICT);
        }

        DispatchOfferEntity offer = offerRepo.findById(offerId)
                .orElseThrow(() -> new ApiException("OFFER_NOT_FOUND", "Offer not found", HttpStatus.NOT_FOUND));
        double surgeMult = offer.getSurgeMultiplier();

        // 2. Capture fresh timestamp strictly AFTER acquiring order & offer locks
        long now = System.currentTimeMillis();
        if (offerRepo.tryAcceptOffer(offerId, riderId, now) != 1) {
            metrics.doubleAssignBlocked.incrementAndGet();
            throw new ApiException("OFFER_CONFLICT", "Offer expired or could not be accepted concurrently", HttpStatus.CONFLICT);
        }

        // 3. Atomically acquire RIDER capacity slot
        if (actorRepo.tryAcquireCapacitySlot(riderId) != 1) {
            throw new ApiException("CAPACITY_EXCEEDED", "Rider is already at max capacity", HttpStatus.CONFLICT);
        }

        String batchId = null;
        List<OrderEntity> riderActive = orderRepo.findByRiderIdAndStatusIn(
                riderId, List.of(OrderStatus.READY, OrderStatus.PICKED_UP));
        if (!riderActive.isEmpty()) {
            OrderEntity first = riderActive.get(0);
            batchId = first.getBatchId() != null
                    ? first.getBatchId()
                    : "bat_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
            if (first.getBatchId() == null) {
                first.setBatchId(batchId);
                orderRepo.save(first);
            }
        }

        Integer eta = null;
        var locOpt = locationStore.get(riderId);
        if (locOpt.isPresent() && order.getPickupLat() != null && order.getPickupLng() != null) {
            double totalKm = GeoUtils.haversineKm(
                    locOpt.get().lat(), locOpt.get().lng(), order.getPickupLat(), order.getPickupLng());
            if (order.getDropoffLat() != null && order.getDropoffLng() != null) {
                totalKm += GeoUtils.haversineKm(
                        order.getPickupLat(), order.getPickupLng(), order.getDropoffLat(), order.getDropoffLng());
            }
            eta = GeoUtils.estimateEtaSeconds(totalKm, 24.0, 0, surgeMult);
        }

        // 4. Bulk CAS assign order (clearAutomatically=true refreshes persistence context)
        if (orderRepo.tryAssignRider(orderId, riderId, eta, batchId, now) != 1) {
            metrics.doubleAssignBlocked.incrementAndGet();
            throw new ApiException("ORDER_ALREADY_ASSIGNED",
                    "Order already assigned to another rider", HttpStatus.CONFLICT);
        }

        offerRepo.supersedeOtherOffers(orderId, offerId, now);
        metrics.ordersAssigned.incrementAndGet();

        OrderEventEntity ev = new OrderEventEntity();
        ev.setOrderId(orderId);
        ev.setFromStatus(OrderStatus.READY.name());
        ev.setToStatus(OrderStatus.READY.name());
        ev.setActorId(riderId);
        ev.setActorRole("rider");
        ev.setReason("Accepted dispatch offer " + offerId + (batchId != null ? " (batch " + batchId + ")" : ""));
        ev.setCreatedAtEpochMs(now);
        ev = eventRepo.save(ev);

        OrderEntity updated = orderRepo.findById(orderId).orElseThrow();
        realtime.publishAfterCommit(orderId, "rider.assigned", Map.of(
                "rider_id", riderId,
                "offer_id", offerId,
                "eta_seconds", updated.getEtaSeconds() != null ? updated.getEtaSeconds() : 0,
                "surge_multiplier", updated.getSurgeMultiplier(),
                "batch_id", updated.getBatchId() != null ? updated.getBatchId() : ""
        ), ev.getId() != null ? String.valueOf(ev.getId()) : null);
        return orderMapper.toResponse(updated, false);
    }

    public Map<String, Object> declineOffer(String riderId, String offerId) {
        long now = System.currentTimeMillis();
        String orderId = txNew.execute(status -> {
            DispatchOfferEntity offer = offerRepo.findById(offerId)
                    .orElseThrow(() -> new ApiException("OFFER_NOT_FOUND", "Offer not found", HttpStatus.NOT_FOUND));
            if (!offer.getRiderId().equals(riderId)) {
                throw new ApiException("FORBIDDEN", "This offer belongs to another rider", HttpStatus.FORBIDDEN);
            }
            if (offerRepo.tryDeclineOffer(offerId, riderId, now) != 1) {
                throw new ApiException("OFFER_NOT_PENDING",
                        "Offer is no longer pending (status: " + offer.getStatus() + ")", HttpStatus.CONFLICT);
            }
            metrics.offersDeclined.incrementAndGet();
            return offer.getOrderId();
        });
        realtime.publishAfterCommit(orderId, "dispatch.offer_declined", Map.of(
                "offer_id", offerId,
                "rider_id", riderId
        ));
        queue.enqueue(orderId);
        return Map.of("ok", true, "offer_id", offerId, "order_id", orderId, "status", "DECLINED");
    }

    @Transactional(readOnly = true)
    public List<OfferItemDto> listPendingOffers(String riderId) {
        long now = System.currentTimeMillis();
        return offerRepo.findByRiderIdAndStatusAndExpiresAtEpochMsGreaterThanOrderByCreatedAtEpochMsAsc(
                        riderId, OfferStatus.PENDING, now)
                .stream()
                .map(o -> new OfferItemDto(
                        o.getId(), o.getOrderId(), o.getStatus().name(),
                        o.getDistanceKm(), o.getExpiresAtEpochMs() / 1000.0, o.getSurgeMultiplier()))
                .toList();
    }

    private Map<String, Long> loadPendingOfferCounts(List<String> riderIds, long now) {
        if (riderIds.isEmpty()) return Map.of();
        Map<String, Long> map = new HashMap<>();
        for (Object[] row : offerRepo.countActiveOffersByRiderIds(riderIds, OfferStatus.PENDING, now)) {
            if (row != null && row.length == 2 && row[0] != null && row[1] instanceof Number n) {
                map.put(String.valueOf(row[0]), n.longValue());
            }
        }
        return map;
    }

    private String findFeasibleBatchCandidateRider(OrderEntity order) {
        if (!props.isEnableBatching() || order.getPickupLat() == null || order.getPickupLng() == null) {
            return null;
        }
        List<OrderEntity> active = orderRepo.findTop100ByStatusNotInOrderByUpdatedAtEpochMsAsc(
                List.of(OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.DELIVERED, OrderStatus.CANCELLED));
        Set<String> candidateRiderIds = active.stream()
                .map(OrderEntity::getRiderId)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        if (candidateRiderIds.isEmpty()) return null;
        Map<String, ActorEntity> riderMap = actorRepo.findByIdInAndRole(candidateRiderIds, Role.RIDER).stream()
                .collect(Collectors.toMap(ActorEntity::getId, a -> a));
        for (OrderEntity cand : active) {
            if (cand.getRiderId() == null || cand.getPickupLat() == null || cand.getPickupLng() == null) continue;
            ActorEntity rider = riderMap.get(cand.getRiderId());
            if (rider == null || rider.getActiveOrders() >= rider.getCapacity()) continue;
            double pickDist = GeoUtils.haversineKm(
                    order.getPickupLat(), order.getPickupLng(), cand.getPickupLat(), cand.getPickupLng());
            if (pickDist > props.getBatchRestaurantRadiusKm()) continue;

            if (order.getDropoffLat() != null && order.getDropoffLng() != null
                    && cand.getDropoffLat() != null && cand.getDropoffLng() != null) {
                double dropDist = GeoUtils.haversineKm(
                        order.getDropoffLat(), order.getDropoffLng(), cand.getDropoffLat(), cand.getDropoffLng());
                if (dropDist > props.getBatchDropoffRadiusKm()) continue;

                double directA = GeoUtils.haversineKm(cand.getPickupLat(), cand.getPickupLng(), cand.getDropoffLat(), cand.getDropoffLng());
                double combined = pickDist
                        + GeoUtils.haversineKm(order.getPickupLat(), order.getPickupLng(), cand.getDropoffLat(), cand.getDropoffLng())
                        + dropDist;
                double detourKm = combined - directA;
                if (detourKm > props.getBatchMaxDetourKm()) continue;
            }
            return cand.getRiderId();
        }
        return null;
    }
}
