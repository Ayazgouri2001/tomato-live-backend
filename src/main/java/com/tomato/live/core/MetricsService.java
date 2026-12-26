package com.tomato.live.core;

import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Operational counters exposed via GET /api/ops/metrics for dispatch monitoring & alerting.
 */
@Component
public class MetricsService {
    public final AtomicLong ordersCreated = new AtomicLong();
    public final AtomicLong ordersAssigned = new AtomicLong();
    public final AtomicLong offersCreated = new AtomicLong();
    public final AtomicLong offersExpired = new AtomicLong();
    public final AtomicLong offersDeclined = new AtomicLong();
    public final AtomicLong doubleAssignBlocked = new AtomicLong();
    public final AtomicLong webhooksProcessed = new AtomicLong();
    public final AtomicLong webhooksRejected = new AtomicLong();
    public final AtomicLong redisFailures = new AtomicLong();
    public final AtomicLong supportQueries = new AtomicLong();

    public Map<String, Long> snapshot() {
        Map<String, Long> m = new LinkedHashMap<>();
        m.put("orders_created", ordersCreated.get());
        m.put("orders_assigned", ordersAssigned.get());
        m.put("offers_created", offersCreated.get());
        m.put("offers_expired", offersExpired.get());
        m.put("offers_declined", offersDeclined.get());
        m.put("double_assign_blocked", doubleAssignBlocked.get());
        m.put("webhooks_processed", webhooksProcessed.get());
        m.put("webhooks_rejected", webhooksRejected.get());
        m.put("redis_failures", redisFailures.get());
        m.put("support_queries", supportQueries.get());
        return m;
    }
}
