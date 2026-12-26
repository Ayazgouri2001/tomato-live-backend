package com.tomato.live.api;

import com.tomato.live.config.AppProperties;
import com.tomato.live.core.ActorPrincipal;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.AuthFilter;
import com.tomato.live.core.MetricsService;
import com.tomato.live.model.Role;
import com.tomato.live.service.DispatchQueue;
import com.tomato.live.store.LocationStore;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@Tag(name = "meta")
public class HealthController {
    private final LocationStore locationStore;
    private final DispatchQueue dispatchQueue;
    private final AppProperties props;
    private final MetricsService metrics;

    public HealthController(LocationStore locationStore, DispatchQueue dispatchQueue,
                            AppProperties props, MetricsService metrics) {
        this.locationStore = locationStore;
        this.dispatchQueue = dispatchQueue;
        this.props = props;
        this.metrics = metrics;
    }

    /** Public liveness probe: exposes ONLY minimal non-sensitive status fields. */
    @GetMapping("/health")
    public Map<String, Object> health() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", "ok");
        m.put("version", "3.0.0");
        m.put("stack", "java-17-spring-boot-3");
        return m;
    }

    /** Global operational metrics & feature flags — strictly ADMIN only. */
    @GetMapping("/api/ops/metrics")
    public Map<String, Object> opsMetrics(HttpServletRequest req) {
        ActorPrincipal p = AuthFilter.requirePrincipal(req);
        if (p.role() != Role.ADMIN) {
            throw new ApiException("FORBIDDEN", "Only admin can view global ops metrics", HttpStatus.FORBIDDEN);
        }
        long now = System.currentTimeMillis();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("online_riders", locationStore.onlineCount(now));
        m.put("dispatch_queue_depth", dispatchQueue.size());
        m.put("redis_enabled", locationStore.isUsingRedis());
        m.put("redis_healthy", locationStore.isRedisHealthy());
        m.put("eval_hooks_enabled", props.isEnableEvalHooks());
        m.put("auto_accept_on_payment", props.isAutoAcceptOnPayment());
        m.put("batching_enabled", props.isEnableBatching());
        m.put("surge_enabled", props.isEnableSurge());
        m.put("counters", metrics.snapshot());
        return m;
    }
}
