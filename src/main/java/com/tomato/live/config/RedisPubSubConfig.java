package com.tomato.live.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.service.RealtimeService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Multi-instance SSE relay listener: subscribes to `tomato:sse:*` on Redis Pub/Sub
 * and fans out received order events to local SSE subscribers on each replica.
 */
@Configuration
@ConditionalOnProperty(name = "tomato.redis-enabled", havingValue = "true")
public class RedisPubSubConfig {
    private static final Logger log = LoggerFactory.getLogger(RedisPubSubConfig.class);

    @Bean
    @SuppressWarnings("unchecked")
    public RedisMessageListenerContainer redisSseListenerContainer(
            RedisConnectionFactory connectionFactory,
            RealtimeService realtimeService,
            ObjectMapper mapper
    ) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener((message, pattern) -> {
            try {
                String json = new String(message.getBody(), StandardCharsets.UTF_8);
                Map<String, Object> env = mapper.readValue(json, Map.class);
                String orderId = String.valueOf(env.get("order_id"));
                String eventType = String.valueOf(env.get("event"));
                Map<String, Object> data = env.get("data") instanceof Map<?, ?> m
                        ? (Map<String, Object>) m : Map.of();
                String sseEventId = env.get("sse_event_id") != null ? String.valueOf(env.get("sse_event_id")) : null;
                realtimeService.broadcastLocal(orderId, eventType, data, sseEventId);
            } catch (Exception e) {
                log.warn("Failed to process Redis Pub/Sub SSE event: {}", e.getMessage());
            }
        }, new PatternTopic(RealtimeService.REDIS_CHANNEL_PREFIX + "*"));
        return container;
    }
}
