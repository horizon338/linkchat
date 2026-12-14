package com.linkchat.message;

import com.linkchat.common.redis.RedisKeys;
import com.linkchat.common.util.JsonUtils;
import com.linkchat.kafka.Topics;
import com.linkchat.message.event.ImStatusEvent;
import com.linkchat.metrics.ImMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Drains dirty conversations' status hashes into Kafka. RENAME makes the
 * drain atomic relative to new DELIVERED writes; new writes land in a fresh
 * hash and stay marked dirty.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StatusFlushJob {

    private final StringRedisTemplate redis;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonUtils json;
    private final ImMetrics metrics;

    @Scheduled(fixedDelay = 2000, initialDelay = 3000)
    public void flush() {
        Set<String> dirty = redis.opsForSet().members(RedisKeys.STATUS_DIRTY);
        if (dirty == null || dirty.isEmpty()) {
            return;
        }
        HashOperations<String, String, String> hash = redis.opsForHash();
        for (String conversationKey : dirty) {
            long conversationId;
            try {
                conversationId = Long.parseLong(conversationKey);
            } catch (NumberFormatException e) {
                redis.opsForSet().remove(RedisKeys.STATUS_DIRTY, conversationKey);
                continue;
            }
            String source = RedisKeys.statusHash(conversationId);
            String temp = source + ":flushing";
            try {
                redis.rename(source, temp);
            } catch (Exception e) {
                // key vanished between SMEMBERS and RENAME; nothing to flush
                redis.opsForSet().remove(RedisKeys.STATUS_DIRTY, conversationKey);
                continue;
            }
            Map<String, String> entries = hash.entries(temp);
            redis.delete(temp);
            if (!entries.isEmpty()) {
                List<ImStatusEvent.StatusUpdate> updates = new ArrayList<>(entries.size());
                entries.forEach((messageId, status) -> updates.add(new ImStatusEvent.StatusUpdate(messageId, status)));
                ImStatusEvent event = new ImStatusEvent(conversationId, updates);
                try {
                    kafkaTemplate.send(Topics.STATUS, conversationKey, json.toJson(event))
                            .get(3, TimeUnit.SECONDS);
                    metrics.statusFlushed(updates.size());
                } catch (Exception e) {
                    log.warn("status flush publish failed conv={}, restoring {} entries",
                            conversationId, updates.size(), e);
                    entries.forEach((messageId, status) -> hash.putIfAbsent(source, messageId, status));
                    redis.opsForSet().add(RedisKeys.STATUS_DIRTY, conversationKey);
                    continue;
                }
            }
            if (!Boolean.TRUE.equals(redis.hasKey(source))) {
                redis.opsForSet().remove(RedisKeys.STATUS_DIRTY, conversationKey);
            }
        }
    }
}
