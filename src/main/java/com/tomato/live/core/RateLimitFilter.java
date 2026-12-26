package com.tomato.live.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.config.AppProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.annotation.Order;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Distributed-ready RateLimitFilter (v23):
 * - Uses atomic Redis Sorted Set Lua sliding window across replicas when Redis is enabled.
 * - Fails closed (503) in production if Redis is disabled, unavailable, or returns null.
 * - Enforces stricter rate limit (20/min) on /api/auth/login and /api/auth/register.
 * - Uses per-connection Redis Sorted Set leases (`rl:sse:leases:<clientKey>`) for SSE concurrency limits.
 *   Each connection owns a unique `connId` lease renewed on every 15s heartbeat (never expires early
 *   for long-lived streams) and removed specifically on emitter completion/timeout/error.
 */
@Component
@Order(1)
public class RateLimitFilter extends OncePerRequestFilter {
    private static final Logger log = LoggerFactory.getLogger(RateLimitFilter.class);
    private static final long WINDOW_MS = 60_000L;
    private static final int AUTH_LIMIT_PER_MINUTE = 20;
    public static final int MAX_CONCURRENT_SSE_PER_CLIENT = 20;
    public static final long SSE_LEASE_TTL_MS = 60_000L;
    public static final String SSE_LEASE_ATTR = "tomato.sse.lease";

    public interface SseLease {
        String connectionId();
        boolean renew();
        void release();
    }

    private static final DefaultRedisScript<Long> SLIDING_WINDOW_SCRIPT = new DefaultRedisScript<>(
            "local key = KEYS[1] " +
            "local now = tonumber(ARGV[1]) " +
            "local cutoff = tonumber(ARGV[2]) " +
            "local limit = tonumber(ARGV[3]) " +
            "local member = ARGV[4] " +
            "redis.call('ZREMRANGEBYSCORE', key, 0, cutoff) " +
            "local current = redis.call('ZCARD', key) " +
            "if current >= limit then return -1 end " +
            "redis.call('ZADD', key, now, member) " +
            "redis.call('PEXPIRE', key, 65000) " +
            "return limit - (current + 1)",
            Long.class
    );

    private static final DefaultRedisScript<Long> SSE_LEASE_ACQUIRE_SCRIPT = new DefaultRedisScript<>(
            "local key = KEYS[1] " +
            "local now = tonumber(ARGV[1]) " +
            "local expiry = tonumber(ARGV[2]) " +
            "local limit = tonumber(ARGV[3]) " +
            "local connId = ARGV[4] " +
            "redis.call('ZREMRANGEBYSCORE', key, '-inf', now) " +
            "local cur = redis.call('ZCARD', key) " +
            "if cur >= limit then return -1 end " +
            "redis.call('ZADD', key, expiry, connId) " +
            "redis.call('PEXPIRE', key, tonumber(ARGV[5])) " +
            "return cur + 1",
            Long.class
    );

    private static final DefaultRedisScript<Long> SSE_LEASE_RENEW_SCRIPT = new DefaultRedisScript<>(
            "local key = KEYS[1] " +
            "local expiry = tonumber(ARGV[1]) " +
            "local connId = ARGV[2] " +
            "local score = redis.call('ZSCORE', key, connId) " +
            "if not score then return 0 end " +
            "redis.call('ZADD', key, expiry, connId) " +
            "redis.call('PEXPIRE', key, tonumber(ARGV[3])) " +
            "return 1",
            Long.class
    );

    private static final DefaultRedisScript<Long> SSE_LEASE_RELEASE_SCRIPT = new DefaultRedisScript<>(
            "local key = KEYS[1] " +
            "local connId = ARGV[1] " +
            "return redis.call('ZREM', key, connId)",
            Long.class
    );

    private final AppProperties props;
    private final ObjectMapper mapper;
    private final StringRedisTemplate redis;
    private final MetricsService metrics;
    private final ConcurrentHashMap<String, Deque<Long>> localBuckets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Long>> localSseLeases = new ConcurrentHashMap<>();

    public RateLimitFilter(AppProperties props, ObjectMapper mapper,
                           ObjectProvider<StringRedisTemplate> redisProvider,
                           MetricsService metrics) {
        this.props = props;
        this.mapper = mapper;
        this.redis = props.isRedisEnabled() ? redisProvider.getIfAvailable() : null;
        this.metrics = metrics;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String path = req.getRequestURI();
        if (!props.isRateLimitEnabled()
                || path.equals("/health")
                || path.startsWith("/actuator")
                || path.equals("/")
                || path.startsWith("/docs")
                || path.startsWith("/swagger-ui")
                || path.startsWith("/openapi.json")) {
            chain.doFilter(req, res);
            return;
        }

        // Rely on req.getRemoteAddr() (with FORWARD_HEADERS_STRATEGY=framework/native behind a trusted proxy).
        String clientKey = req.getRemoteAddr() != null ? req.getRemoteAddr() : "unknown";

        if (path.endsWith("/track")) {
            SseLease lease = acquireSseLease(clientKey);
            if (lease == null) {
                res.setStatus(429);
                res.setHeader("Retry-After", "5");
                res.setContentType(MediaType.APPLICATION_JSON_VALUE);
                mapper.writeValue(res.getWriter(), ErrorResponse.of(
                        "SSE_CONNECTION_LIMIT",
                        "Too many concurrent tracking streams from this client",
                        Map.of("max_concurrent_sse", MAX_CONCURRENT_SSE_PER_CLIENT),
                        UUID.randomUUID().toString()
                ));
                return;
            }
            req.setAttribute(SSE_LEASE_ATTR, lease);
            try {
                chain.doFilter(req, res);
            } finally {
                if (!req.isAsyncStarted()) {
                    lease.release();
                }
            }
            return;
        }

        boolean isAuthRoute = path.equals("/api/auth/login") || path.equals("/api/auth/register");
        String bucketKey = isAuthRoute ? "auth:" + clientKey : clientKey;
        int limit = isAuthRoute ? Math.min(AUTH_LIMIT_PER_MINUTE, props.getRateLimitPerMinute()) : props.getRateLimitPerMinute();
        int[] result = checkQuota(bucketKey, limit);
        int remaining = result[0];
        boolean usedRedis = result[1] == 1;

        res.setHeader("X-RateLimit-Limit", String.valueOf(limit));
        res.setHeader("X-RateLimit-Remaining", String.valueOf(Math.max(0, remaining)));
        res.setHeader("X-RateLimit-Backend", usedRedis ? "redis-sliding-window" : "local-fallback");

        if (remaining == -2) {
            res.setStatus(503);
            res.setHeader("Retry-After", "5");
            res.setContentType(MediaType.APPLICATION_JSON_VALUE);
            mapper.writeValue(res.getWriter(), ErrorResponse.of(
                    "RATE_LIMITER_UNAVAILABLE",
                    "Distributed rate limiter unavailable; please retry shortly",
                    Map.of("retry_after_seconds", 5),
                    UUID.randomUUID().toString()
            ));
            return;
        }
        if (remaining < 0) {
            res.setStatus(429);
            res.setHeader("Retry-After", "10");
            res.setContentType(MediaType.APPLICATION_JSON_VALUE);
            mapper.writeValue(res.getWriter(), ErrorResponse.of(
                    "RATE_LIMITED",
                    "Too many requests; please retry shortly",
                    Map.of("retry_after_seconds", 10),
                    UUID.randomUUID().toString()
            ));
            return;
        }
        chain.doFilter(req, res);
    }

    private SseLease acquireSseLease(String clientKey) {
        String connId = UUID.randomUUID().toString();
        AtomicBoolean released = new AtomicBoolean(false);
        long now = System.currentTimeMillis();
        long expiry = now + SSE_LEASE_TTL_MS;
        long keyTtlMs = SSE_LEASE_TTL_MS + 30_000L;

        if (redis != null) {
            String key = "rl:sse:leases:" + clientKey;
            try {
                Long res = redis.execute(
                        SSE_LEASE_ACQUIRE_SCRIPT,
                        Collections.singletonList(key),
                        String.valueOf(now),
                        String.valueOf(expiry),
                        String.valueOf(MAX_CONCURRENT_SSE_PER_CLIENT),
                        connId,
                        String.valueOf(keyTtlMs)
                );
                if (res != null && res < 0) {
                    return null;
                }
                if (res != null) {
                    return new SseLease() {
                        @Override
                        public String connectionId() { return connId; }

                        @Override
                        public boolean renew() {
                            if (released.get()) return false;
                            long nextExpiry = System.currentTimeMillis() + SSE_LEASE_TTL_MS;
                            try {
                                Long renewed = redis.execute(
                                        SSE_LEASE_RENEW_SCRIPT,
                                        Collections.singletonList(key),
                                        String.valueOf(nextExpiry),
                                        connId,
                                        String.valueOf(keyTtlMs)
                                );
                                if (renewed == null || renewed == 0L) {
                                    log.warn("Redis SSE lease {} expired or missing during renewal", connId);
                                    return false;
                                }
                                return true;
                            } catch (Exception e) {
                                metrics.redisFailures.incrementAndGet();
                                log.warn("Redis SSE lease renew failed for {}: {}", connId, e.getMessage());
                                return false;
                            }
                        }

                        @Override
                        public void release() {
                            if (released.compareAndSet(false, true)) {
                                try {
                                    redis.execute(SSE_LEASE_RELEASE_SCRIPT, Collections.singletonList(key), connId);
                                } catch (Exception e) {
                                    log.debug("Redis SSE lease release failed for {}: {}", connId, e.getMessage());
                                }
                            }
                        }
                    };
                }
            } catch (Exception e) {
                metrics.redisFailures.incrementAndGet();
                if (isProduction()) {
                    log.warn("Redis SSE lease limiter unavailable in production — failing closed: {}", e.getMessage());
                    return null;
                }
            }
        }
        if (isProduction()) {
            return null;
        }
        ConcurrentHashMap<String, Long> leases = localSseLeases.computeIfAbsent(clientKey, k -> new ConcurrentHashMap<>());
        synchronized (leases) {
            leases.entrySet().removeIf(e -> e.getValue() <= now);
            if (leases.size() >= MAX_CONCURRENT_SSE_PER_CLIENT) {
                return null;
            }
            leases.put(connId, expiry);
        }
        return new SseLease() {
            @Override
            public String connectionId() { return connId; }

            @Override
            public boolean renew() {
                if (released.get()) return false;
                synchronized (leases) {
                    if (leases.containsKey(connId)) {
                        leases.put(connId, System.currentTimeMillis() + SSE_LEASE_TTL_MS);
                        return true;
                    }
                }
                return false;
            }

            @Override
            public void release() {
                if (released.compareAndSet(false, true)) {
                    synchronized (leases) {
                        leases.remove(connId);
                        if (leases.isEmpty()) {
                            localSseLeases.remove(clientKey, leases);
                        }
                    }
                }
            }
        };
    }

    private boolean isProduction() {
        String env = props.getEnv();
        return "production".equalsIgnoreCase(env) || "prod".equalsIgnoreCase(env);
    }

    private int[] checkQuota(String clientKey, int limit) {
        long now = System.currentTimeMillis();
        long cutoff = now - WINDOW_MS;

        if (redis != null) {
            try {
                String key = "rl:sw:" + clientKey;
                String member = now + ":" + UUID.randomUUID();
                Long rem = redis.execute(
                        SLIDING_WINDOW_SCRIPT,
                        Collections.singletonList(key),
                        String.valueOf(now),
                        String.valueOf(cutoff),
                        String.valueOf(limit),
                        member
                );
                if (rem != null) {
                    return new int[]{rem.intValue(), 1};
                }
                metrics.redisFailures.incrementAndGet();
                if (isProduction()) {
                    log.warn("Redis rate limiter returned null in production — failing closed (503)");
                    return new int[]{-2, 1};
                }
                log.warn("Redis rate limiter returned null in non-prod, using local fallback");
            } catch (Exception e) {
                metrics.redisFailures.incrementAndGet();
                if (isProduction()) {
                    log.warn("Redis rate limiter unavailable in production — failing closed (503): {}", e.getMessage());
                    return new int[]{-2, 1};
                }
                log.warn("Redis sliding-window rate limiter unavailable in non-prod, using local fallback: {}", e.getMessage());
            }
        }

        if (isProduction()) {
            log.warn("Redis rate limiter disabled or bean unavailable in production — failing closed (503)");
            return new int[]{-2, 0};
        }

        Deque<Long> dq = localBuckets.computeIfAbsent(clientKey, k -> new ArrayDeque<>());
        synchronized (dq) {
            while (!dq.isEmpty() && dq.peekFirst() <= cutoff) {
                dq.pollFirst();
            }
            if (dq.size() >= limit) return new int[]{-1, 0};
            dq.addLast(now);
            return new int[]{limit - dq.size(), 0};
        }
    }
}
