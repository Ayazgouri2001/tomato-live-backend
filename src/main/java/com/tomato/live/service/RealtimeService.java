package com.tomato.live.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.config.AppProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * M5: Realtime SSE fan-out broker (v21):
 * - Register-before-DB-read buffering with bounded MAX_BUFFER_SIZE (200); on overflow marks
 *   overflowed=true and closes stream so client reconnects cleanly with Last-Event-ID.
 * - Drops transient null-ID buffered events enqueued prior to snapshotEpochMs during replay drain
 *   so pre-snapshot location/transient events are not emitted out of order after the snapshot.
 * - Multi-instance Redis Pub/Sub relay preserving sse_event_id.
 */
@Service
public class RealtimeService {
    private static final Logger log = LoggerFactory.getLogger(RealtimeService.class);
    public static final String REDIS_CHANNEL_PREFIX = "tomato:sse:";
    public static final int MAX_BUFFER_SIZE = 200;

    private record PendingEvent(String eventType, Map<String, Object> data, String sseEventId, long enqueuedAtMs) {}

    public static final class SubscriberSession {
        final SseEmitter emitter;
        final AtomicBoolean replaying = new AtomicBoolean(true);
        final AtomicBoolean overflowed = new AtomicBoolean(false);
        final AtomicInteger bufferedCount = new AtomicInteger(0);
        final ConcurrentLinkedQueue<PendingEvent> buffer = new ConcurrentLinkedQueue<>();
        volatile com.tomato.live.core.RateLimitFilter.SseLease lease;
        long maxCursor = -1L;

        SubscriberSession(SseEmitter emitter) {
            this.emitter = emitter;
        }

        public SseEmitter emitter() {
            return emitter;
        }

        public void attachLease(com.tomato.live.core.RateLimitFilter.SseLease lease) {
            this.lease = lease;
        }

        public boolean isOverflowed() {
            return overflowed.get();
        }
    }

    private final ConcurrentHashMap<String, CopyOnWriteArrayList<SubscriberSession>> subscribers = new ConcurrentHashMap<>();
    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;

    public RealtimeService(AppProperties props,
                           ObjectProvider<StringRedisTemplate> redisProvider,
                           ObjectMapper mapper) {
        this.redis = props.isRedisEnabled() ? redisProvider.getIfAvailable() : null;
        this.mapper = mapper;
    }

    public SubscriberSession openBufferingSession(String orderId) {
        SseEmitter emitter = new SseEmitter(0L);
        SubscriberSession session = new SubscriberSession(emitter);
        subscribers.computeIfAbsent(orderId, k -> new CopyOnWriteArrayList<>()).add(session);

        emitter.onCompletion(() -> remove(orderId, session));
        emitter.onTimeout(() -> remove(orderId, session));
        emitter.onError(e -> remove(orderId, session));
        return session;
    }

    public void sendReplayEvent(String orderId, SubscriberSession session, Map<String, Object> ev, String sseEventId) {
        long parsed = parseLongId(sseEventId);
        if (parsed > session.maxCursor) session.maxCursor = parsed;
        sendToSession(orderId, session, "order.status", ev, sseEventId);
    }

    public SseEmitter finishReplayAndDrain(String orderId, SubscriberSession session, Map<String, Object> snapshot) {
        return finishReplayAndDrain(orderId, session, snapshot, System.currentTimeMillis());
    }

    public SseEmitter finishReplayAndDrain(String orderId, SubscriberSession session,
                                           Map<String, Object> snapshot, long snapshotEpochMs) {
        if (session.isOverflowed()) {
            closeSession(orderId, session);
            return session.emitter;
        }
        if (snapshot != null && snapshot.get("last_event_id") != null) {
            long snapId = parseLongId(String.valueOf(snapshot.get("last_event_id")));
            if (snapId > session.maxCursor) session.maxCursor = snapId;
        }
        String snapshotEventId = session.maxCursor >= 0L ? String.valueOf(session.maxCursor) : null;
        sendToSession(orderId, session, "order.snapshot", snapshot, snapshotEventId);

        synchronized (session) {
            if (session.isOverflowed()) {
                closeSession(orderId, session);
                return session.emitter;
            }
            PendingEvent pe;
            while ((pe = session.buffer.poll()) != null) {
                session.bufferedCount.decrementAndGet();
                long pid = parseLongId(pe.sseEventId());
                if (pid >= 0L && pid <= session.maxCursor) continue;
                // Discard transient (no SSE ID) events buffered BEFORE snapshot completed
                if (pid < 0L && pe.enqueuedAtMs() < snapshotEpochMs) continue;
                sendToSession(orderId, session, pe.eventType(), pe.data(), pe.sseEventId());
            }
            session.replaying.set(false);
        }
        return session.emitter;
    }

    public void closeSession(String orderId, SubscriberSession session) {
        remove(orderId, session);
        try {
            session.emitter.complete();
        } catch (Exception ignored) {
        }
    }

    public SseEmitter subscribe(String orderId, Map<String, Object> initialSnapshot) {
        return subscribe(orderId, initialSnapshot, List.of());
    }

    public SseEmitter subscribe(String orderId, Map<String, Object> initialSnapshot,
                                List<Map<String, Object>> replayEvents) {
        SubscriberSession session = openBufferingSession(orderId);
        long snapshotEpochMs = System.currentTimeMillis();
        if (replayEvents != null) {
            for (Map<String, Object> ev : replayEvents) {
                Object eid = ev.get("event_id");
                sendReplayEvent(orderId, session, ev, eid != null ? String.valueOf(eid) : null);
            }
        }
        return finishReplayAndDrain(orderId, session, initialSnapshot, snapshotEpochMs);
    }

    public void publishAfterCommit(String orderId, String eventType, Map<String, Object> data) {
        publishAfterCommit(orderId, eventType, data, null);
    }

    public void publishAfterCommit(String orderId, String eventType, Map<String, Object> data, String sseEventId) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    publish(orderId, eventType, data, sseEventId);
                }
            });
        } else {
            publish(orderId, eventType, data, sseEventId);
        }
    }

    public void publish(String orderId, String eventType, Map<String, Object> data) {
        publish(orderId, eventType, data, null);
    }

    public void publish(String orderId, String eventType, Map<String, Object> data, String sseEventId) {
        if (redis != null) {
            try {
                Map<String, Object> envelope = new LinkedHashMap<>();
                envelope.put("order_id", orderId);
                envelope.put("event", eventType);
                envelope.put("data", data != null ? data : Map.of());
                if (sseEventId != null && !sseEventId.isBlank()) {
                    envelope.put("sse_event_id", sseEventId);
                }
                redis.convertAndSend(REDIS_CHANNEL_PREFIX + orderId, mapper.writeValueAsString(envelope));
                return;
            } catch (Exception e) {
                log.warn("Redis Pub/Sub publish failed for order {}, falling back to local broadcast (other replicas rely on DB replay / snapshot resync): {}",
                        orderId, e.getMessage());
                Map<String, Object> degraded = new LinkedHashMap<>(data != null ? data : Map.of());
                degraded.put("degraded_fanout", true);
                broadcastLocal(orderId, eventType, degraded, sseEventId);
                return;
            }
        }
        broadcastLocal(orderId, eventType, data, sseEventId);
    }

    public void broadcastLocal(String orderId, String eventType, Map<String, Object> data) {
        broadcastLocal(orderId, eventType, data, null);
    }

    public void broadcastLocal(String orderId, String eventType, Map<String, Object> data, String sseEventId) {
        List<SubscriberSession> list = subscribers.get(orderId);
        if (list == null || list.isEmpty()) return;
        long now = System.currentTimeMillis();
        for (SubscriberSession session : list) {
            if (session.replaying.get()) {
                synchronized (session) {
                    if (session.replaying.get()) {
                        if (session.bufferedCount.get() >= MAX_BUFFER_SIZE) {
                            session.overflowed.set(true);
                            session.buffer.clear();
                            session.bufferedCount.set(0);
                            log.warn("SSE replay buffer overflow ({}) for order {}; closing session for clean reconnect",
                                    MAX_BUFFER_SIZE, orderId);
                            closeSession(orderId, session);
                            continue;
                        }
                        session.buffer.offer(new PendingEvent(eventType, data, sseEventId, now));
                        session.bufferedCount.incrementAndGet();
                        continue;
                    }
                }
            }
            sendToSession(orderId, session, eventType, data, sseEventId);
        }
    }

    @Scheduled(fixedRate = 15000)
    public void sendHeartbeats() {
        for (Map.Entry<String, CopyOnWriteArrayList<SubscriberSession>> entry : subscribers.entrySet()) {
            String orderId = entry.getKey();
            for (SubscriberSession session : entry.getValue()) {
                try {
                    session.emitter.send(SseEmitter.event().comment("heartbeat"));
                    if (session.lease != null && !session.lease.renew()) {
                        log.warn("Closing SSE session for order {} because lease renewal failed", orderId);
                        closeSession(orderId, session);
                    }
                } catch (IOException | IllegalStateException e) {
                    remove(orderId, session);
                }
            }
        }
    }

    private void sendToSession(String orderId, SubscriberSession session, String eventType,
                               Map<String, Object> data, String sseEventId) {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("event", eventType);
        envelope.put("order_id", orderId);
        envelope.put("data", data);
        envelope.put("ts", Instant.now().toEpochMilli() / 1000.0);
        try {
            SseEmitter.SseEventBuilder builder = SseEmitter.event().name(eventType).data(envelope);
            if (sseEventId != null && !sseEventId.isBlank()) {
                builder.id(sseEventId);
            }
            session.emitter.send(builder);
        } catch (IOException | IllegalStateException e) {
            remove(orderId, session);
        }
    }

    private void remove(String orderId, SubscriberSession session) {
        CopyOnWriteArrayList<SubscriberSession> list = subscribers.get(orderId);
        if (list != null) {
            list.remove(session);
            if (list.isEmpty()) subscribers.remove(orderId);
        }
        if (session.lease != null) {
            session.lease.release();
        }
    }

    private static long parseLongId(String s) {
        if (s == null || s.isBlank()) return -1L;
        try {
            return Long.parseLong(s.trim());
        } catch (NumberFormatException e) {
            return -1L;
        }
    }
}
