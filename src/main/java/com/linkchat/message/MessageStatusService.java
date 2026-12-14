package com.linkchat.message;

import com.linkchat.common.redis.RedisKeys;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Hot message status in Redis. Delivered statuses are pushed to Kafka by
 * StatusFlushJob and bulk-persisted by StatusConsumer; DB insert already
 * writes SENT, so only forward transitions are flushed.
 */
@Service
@RequiredArgsConstructor
public class MessageStatusService {

    private final StringRedisTemplate redis;

    public void markSending(long conversationId, long messageId) {
        String key = RedisKeys.statusHash(conversationId);
        redis.opsForHash().put(key, String.valueOf(messageId), "SENDING");
        redis.expire(key, Duration.ofHours(1));
    }

    public void markSent(long conversationId, long messageId) {
        String key = RedisKeys.statusHash(conversationId);
        redis.opsForHash().put(key, String.valueOf(messageId), "SENT");
        redis.expire(key, Duration.ofHours(1));
    }

    public void markDelivered(long conversationId, long messageId) {
        String key = RedisKeys.statusHash(conversationId);
        redis.opsForHash().put(key, String.valueOf(messageId), "DELIVERED");
        redis.expire(key, Duration.ofHours(1));
        redis.opsForSet().add(RedisKeys.STATUS_DIRTY, String.valueOf(conversationId));
    }

    public void clear(long conversationId, long messageId) {
        redis.opsForHash().delete(RedisKeys.statusHash(conversationId), String.valueOf(messageId));
    }
}
