package com.tomato.live.store;

import com.tomato.live.config.AppProperties;
import com.tomato.live.core.GeoUtils;
import com.tomato.live.core.MetricsService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.geo.*;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * High-frequency rider location store (v21):
 * - Single atomic Redis Lua script updates GEO, last_seen, and metadata together ONLY when
 *   incoming timestamp >= stored timestamp (monotonic GPS updates).
 * - Atomic Redis Lua script for pruneOffline() re-checks score <= cutoff before deleting so
 *   a concurrent fresh GPS ping is never accidentally removed.
 * - Consistent fail-closed policy when Redis is enabled.
 */
@Component
public class LocationStore {
    private static final Logger log = LoggerFactory.getLogger(LocationStore.class);
    private static final String REDIS_GEO_KEY = "riders:geo";
    private static final String REDIS_LAST_SEEN_KEY = "riders:last_seen";
    private static final String REDIS_META_PREFIX = "riders:meta:";

    private static final DefaultRedisScript<Long> ATOMIC_UPDATE_SCRIPT = new DefaultRedisScript<>(
            "local geoKey = KEYS[1] " +
            "local zKey = KEYS[2] " +
            "local metaKey = KEYS[3] " +
            "local rid = ARGV[1] " +
            "local lng = tonumber(ARGV[2]) " +
            "local lat = tonumber(ARGV[3]) " +
            "local ts = tonumber(ARGV[4]) " +
            "local gh = ARGV[5] " +
            "local heading = ARGV[6] " +
            "local speed = ARGV[7] " +
            "local prev = redis.call('ZSCORE', zKey, rid) " +
            "if prev and tonumber(prev) > ts then return 0 end " +
            "redis.call('GEOADD', geoKey, lng, lat, rid) " +
            "redis.call('ZADD', zKey, ts, rid) " +
            "redis.call('HSET', metaKey, 'geohash', gh, 'updated_at', tostring(ts)) " +
            "if heading ~= '' then redis.call('HSET', metaKey, 'heading', heading) else redis.call('HDEL', metaKey, 'heading') end " +
            "if speed ~= '' then redis.call('HSET', metaKey, 'speed_kmh', speed) else redis.call('HDEL', metaKey, 'speed_kmh') end " +
            "return 1",
            Long.class
    );

    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> ATOMIC_NEAREST_SCRIPT = new DefaultRedisScript<>(
            "local geoKey = KEYS[1] " +
            "local zKey = KEYS[2] " +
            "local lng = ARGV[1] " +
            "local lat = ARGV[2] " +
            "local radiusKm = ARGV[3] " +
            "local cutoff = tonumber(ARGV[4]) " +
            "local maxFresh = tonumber(ARGV[5]) " +
            "local out = {} " +
            "local seen = {} " +
            "local window = 100 " +
            "local maxWindow = 1600 " +
            "while window <= maxWindow and #out < maxFresh do " +
            "  local hits = redis.call('GEORADIUS', geoKey, lng, lat, radiusKm, 'km', 'WITHDIST', 'WITHCOORD', 'COUNT', window, 'ASC') " +
            "  for i = 1, #hits do " +
            "    local entry = hits[i] " +
            "    local rid = entry[1] " +
            "    if not seen[rid] then " +
            "      seen[rid] = true " +
            "      local score = redis.call('ZSCORE', zKey, rid) " +
            "      if score and tonumber(score) >= cutoff then " +
            "        local dist = entry[2] " +
            "        local coord = entry[3] " +
            "        table.insert(out, rid .. '|' .. dist .. '|' .. coord[2] .. '|' .. coord[1] .. '|' .. score) " +
            "        if #out >= maxFresh then break end " +
            "      end " +
            "    end " +
            "  end " +
            "  if #hits < window then break end " +
            "  window = window * 2 " +
            "end " +
            "return out",
            List.class
    );

    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> ATOMIC_PRUNE_SCRIPT = new DefaultRedisScript<>(
            "local geoKey = KEYS[1] " +
            "local zKey = KEYS[2] " +
            "local metaPrefix = ARGV[1] " +
            "local cutoff = tonumber(ARGV[2]) " +
            "local stale = redis.call('ZRANGEBYSCORE', zKey, '-inf', cutoff, 'LIMIT', 0, 200) " +
            "local removed = {} " +
            "for i = 1, #stale do " +
            "  local rid = stale[i] " +
            "  local score = redis.call('ZSCORE', zKey, rid) " +
            "  if score and tonumber(score) <= cutoff then " +
            "    redis.call('ZREM', geoKey, rid) " +
            "    redis.call('ZREM', zKey, rid) " +
            "    redis.call('DEL', metaPrefix .. rid) " +
            "    table.insert(removed, rid) " +
            "  end " +
            "end " +
            "return removed",
            List.class
    );

    public record RiderLocation(
            String riderId,
            double lat,
            double lng,
            Double heading,
            Double speedKmh,
            long updatedAtEpochMs,
            String geohash
    ) {
        public boolean isOnline(long nowMs, long offlineSeconds) {
            return (nowMs - updatedAtEpochMs) <= offlineSeconds * 1000L;
        }
    }

    public record NearbyRider(RiderLocation location, double distanceKm) {}
    public record UpdateResult(RiderLocation location, boolean accepted) {}

    private final AppProperties props;
    private final StringRedisTemplate redis;
    private final MetricsService metrics;
    private final ConcurrentHashMap<String, RiderLocation> localStore = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Set<String>> geoCells = new ConcurrentHashMap<>();
    private volatile boolean redisHealthy = true;

    public LocationStore(AppProperties props,
                         ObjectProvider<StringRedisTemplate> redisProvider,
                         MetricsService metrics) {
        this.props = props;
        this.redis = props.isRedisEnabled() ? redisProvider.getIfAvailable() : null;
        this.metrics = metrics;
    }

    public boolean isUsingRedis() {
        return redis != null;
    }

    public boolean isRedisHealthy() {
        return redis == null || redisHealthy;
    }

    public RiderLocation update(String riderId, double lat, double lng, Double heading, Double speedKmh, long timestampMs) {
        return updateWithStatus(riderId, lat, lng, heading, speedKmh, timestampMs).location();
    }

    public UpdateResult updateWithStatus(String riderId, double lat, double lng, Double heading, Double speedKmh, long timestampMs) {
        String gh = GeoUtils.geohashEncode(lat, lng, 6);
        RiderLocation next = new RiderLocation(riderId, lat, lng, heading, speedKmh, timestampMs, gh);

        if (redis != null) {
            try {
                Long applied = redis.execute(
                        ATOMIC_UPDATE_SCRIPT,
                        List.of(REDIS_GEO_KEY, REDIS_LAST_SEEN_KEY, REDIS_META_PREFIX + riderId),
                        riderId,
                        String.valueOf(lng),
                        String.valueOf(lat),
                        String.valueOf(timestampMs),
                        gh,
                        heading != null ? String.valueOf(heading) : "",
                        speedKmh != null ? String.valueOf(speedKmh) : ""
                );
                redisHealthy = true;
                if (applied != null && applied == 0L) {
                    return new UpdateResult(get(riderId).orElse(next), false);
                }
            } catch (Exception e) {
                redisHealthy = false;
                metrics.redisFailures.incrementAndGet();
                log.warn("Redis atomic location update failed for rider {} (fail-closed): {}",
                        riderId, e.getMessage());
                throw new IllegalStateException("Location store (Redis) unavailable", e);
            }
            return new UpdateResult(next, true);
        }

        // Local dev fallback: enforce monotonic timestamp ordering atomically per rider
        RiderLocation[] resultHolder = new RiderLocation[1];
        boolean[] acceptedHolder = new boolean[]{true};
        localStore.compute(riderId, (id, prev) -> {
            if (prev != null && timestampMs < prev.updatedAtEpochMs()) {
                resultHolder[0] = prev;
                acceptedHolder[0] = false;
                return prev;
            }
            if (prev != null && !prev.geohash().equals(gh)) {
                Set<String> oldCell = geoCells.get(prev.geohash());
                if (oldCell != null) oldCell.remove(riderId);
            }
            geoCells.computeIfAbsent(gh, k -> ConcurrentHashMap.newKeySet()).add(riderId);
            resultHolder[0] = next;
            return next;
        });
        return new UpdateResult(resultHolder[0], acceptedHolder[0]);
    }

    public void remove(String riderId) {
        if (redis != null) {
            try {
                redis.opsForGeo().remove(REDIS_GEO_KEY, riderId);
                redis.opsForZSet().remove(REDIS_LAST_SEEN_KEY, riderId);
                redis.delete(REDIS_META_PREFIX + riderId);
            } catch (Exception e) {
                log.warn("Redis compensating removal failed for rider {}: {}", riderId, e.getMessage());
            }
            return;
        }
        RiderLocation prev = localStore.remove(riderId);
        if (prev != null) {
            Set<String> cell = geoCells.get(prev.geohash());
            if (cell != null) cell.remove(riderId);
        }
    }

    public Optional<RiderLocation> get(String riderId) {
        if (redis != null) {
            try {
                List<Point> positions = redis.opsForGeo().position(REDIS_GEO_KEY, riderId);
                Double lastSeen = redis.opsForZSet().score(REDIS_LAST_SEEN_KEY, riderId);
                if (positions != null && !positions.isEmpty() && positions.get(0) != null && lastSeen != null) {
                    Point pt = positions.get(0);
                    Map<Object, Object> meta = redis.opsForHash().entries(REDIS_META_PREFIX + riderId);
                    Double heading = meta.get("heading") != null ? Double.parseDouble(String.valueOf(meta.get("heading"))) : null;
                    Double speed = meta.get("speed_kmh") != null ? Double.parseDouble(String.valueOf(meta.get("speed_kmh"))) : null;
                    String gh = meta.get("geohash") != null
                            ? String.valueOf(meta.get("geohash"))
                            : GeoUtils.geohashEncode(pt.getY(), pt.getX(), 6);
                    redisHealthy = true;
                    return Optional.of(new RiderLocation(riderId, pt.getY(), pt.getX(), heading, speed, lastSeen.longValue(), gh));
                }
                return Optional.empty();
            } catch (Exception e) {
                redisHealthy = false;
                metrics.redisFailures.incrementAndGet();
                log.warn("Redis location read failed for rider {} (fail-closed): {}", riderId, e.getMessage());
                return Optional.empty();
            }
        }
        return Optional.ofNullable(localStore.get(riderId));
    }

    public boolean isOnline(String riderId, long nowMs) {
        if (redis != null) {
            try {
                Double lastSeen = redis.opsForZSet().score(REDIS_LAST_SEEN_KEY, riderId);
                redisHealthy = true;
                return lastSeen != null && (nowMs - lastSeen.longValue()) <= props.getRiderOfflineSeconds() * 1000L;
            } catch (Exception e) {
                redisHealthy = false;
                metrics.redisFailures.incrementAndGet();
                log.warn("Redis isOnline failed for rider {} (fail-closed): {}", riderId, e.getMessage());
                return false;
            }
        }
        RiderLocation loc = localStore.get(riderId);
        return loc != null && loc.isOnline(nowMs, props.getRiderOfflineSeconds());
    }

    public List<NearbyRider> findNearest(double lat, double lng, double radiusKm, Set<String> exclude, long nowMs) {
        if (redis != null) {
            try {
                long cutoff = nowMs - props.getRiderOfflineSeconds() * 1000L;
                List<?> rows = redis.execute(
                        ATOMIC_NEAREST_SCRIPT,
                        List.of(REDIS_GEO_KEY, REDIS_LAST_SEEN_KEY),
                        String.valueOf(lng),
                        String.valueOf(lat),
                        String.valueOf(radiusKm),
                        String.valueOf(cutoff),
                        "100"
                );
                redisHealthy = true;
                if (rows == null || rows.isEmpty()) return List.of();

                List<NearbyRider> out = new ArrayList<>();
                for (Object row : rows) {
                    if (row == null) continue;
                    String[] parts = String.valueOf(row).split("\\|");
                    if (parts.length < 5) continue;
                    String rid = parts[0];
                    if (exclude != null && exclude.contains(rid)) continue;
                    double distKm = Double.parseDouble(parts[1]);
                    double rLat = Double.parseDouble(parts[2]);
                    double rLng = Double.parseDouble(parts[3]);
                    long lastSeen = (long) Double.parseDouble(parts[4]);
                    RiderLocation loc = new RiderLocation(rid, rLat, rLng, null, null,
                            lastSeen, GeoUtils.geohashEncode(rLat, rLng, 6));
                    out.add(new NearbyRider(loc, distKm));
                }
                return out;
            } catch (Exception e) {
                redisHealthy = false;
                metrics.redisFailures.incrementAndGet();
                log.warn("Redis findNearest failed (fail-closed): {}", e.getMessage());
                return List.of();
            }
        }

        List<NearbyRider> results = new ArrayList<>();
        for (RiderLocation loc : localStore.values()) {
            if (exclude != null && exclude.contains(loc.riderId())) continue;
            if (!loc.isOnline(nowMs, props.getRiderOfflineSeconds())) continue;
            double dist = GeoUtils.haversineKm(lat, lng, loc.lat(), loc.lng());
            if (dist <= radiusKm) results.add(new NearbyRider(loc, dist));
        }
        results.sort(Comparator.comparingDouble(NearbyRider::distanceKm));
        return results;
    }

    public List<String> pruneOffline(long nowMs) {
        List<String> removed = new ArrayList<>();
        long cutoff = nowMs - props.getRiderOfflineSeconds() * 1000L;

        if (redis != null) {
            try {
                List<?> res = redis.execute(
                        ATOMIC_PRUNE_SCRIPT,
                        List.of(REDIS_GEO_KEY, REDIS_LAST_SEEN_KEY),
                        REDIS_META_PREFIX,
                        String.valueOf(cutoff)
                );
                if (res != null) {
                    for (Object o : res) {
                        if (o != null) removed.add(String.valueOf(o));
                    }
                }
                redisHealthy = true;
            } catch (Exception e) {
                redisHealthy = false;
                metrics.redisFailures.incrementAndGet();
            }
            return removed;
        }

        for (Map.Entry<String, RiderLocation> entry : localStore.entrySet()) {
            if (!entry.getValue().isOnline(nowMs, props.getRiderOfflineSeconds())) {
                String rid = entry.getKey();
                RiderLocation loc = entry.getValue();
                if (localStore.remove(rid, loc)) {
                    Set<String> cell = geoCells.get(loc.geohash());
                    if (cell != null) cell.remove(rid);
                    removed.add(rid);
                }
            }
        }
        return removed;
    }

    public long onlineCount(long nowMs) {
        if (redis != null) {
            try {
                long cutoff = nowMs - props.getRiderOfflineSeconds() * 1000L;
                Long cnt = redis.opsForZSet().count(REDIS_LAST_SEEN_KEY, cutoff, Double.POSITIVE_INFINITY);
                redisHealthy = true;
                return cnt != null ? cnt : 0L;
            } catch (Exception e) {
                redisHealthy = false;
                metrics.redisFailures.incrementAndGet();
                log.warn("Redis onlineCount failed (fail-closed): {}", e.getMessage());
                return 0L;
            }
        }
        return localStore.values().stream()
                .filter(l -> l.isOnline(nowMs, props.getRiderOfflineSeconds()))
                .count();
    }
}
