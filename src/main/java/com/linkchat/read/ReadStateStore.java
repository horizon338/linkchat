package com.linkchat.read;

import com.linkchat.common.redis.RedisKeys;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

/**
 * Read watermark storage. Redis holds the hot value, MySQL is the durable copy
 * (fed by the im.read Kafka topic).
 */
@Service
@RequiredArgsConstructor
public class ReadStateStore {

    private final StringRedisTemplate redis;
    private final JdbcTemplate jdbc;

    public long getReadSeq(long conversationId, long userId) {
        String value = redis.opsForValue().get(RedisKeys.readSeq(conversationId, userId));
        if (value != null) {
            return Long.parseLong(value);
        }
        List<Long> rows = jdbc.query(
                "SELECT last_read_seq FROM im_read_receipt WHERE conversation_id = ? AND user_id = ?",
                (rs, rowNum) -> rs.getLong(1), conversationId, userId);
        long seq = rows.isEmpty() ? 0L : rows.get(0);
        if (seq > 0) {
            redis.opsForValue().set(RedisKeys.readSeq(conversationId, userId),
                    String.valueOf(seq), Duration.ofDays(7));
        }
        return seq;
    }

    public void setReadSeq(long conversationId, long userId, long seq) {
        redis.opsForValue().set(RedisKeys.readSeq(conversationId, userId),
                String.valueOf(seq), Duration.ofDays(7));
    }

    public void upsert(long conversationId, long userId, long seq) {
        jdbc.update("""
                INSERT INTO im_read_receipt(conversation_id, user_id, last_read_seq)
                VALUES (?, ?, ?)
                ON DUPLICATE KEY UPDATE
                  last_read_seq = GREATEST(last_read_seq, VALUES(last_read_seq))
                """, conversationId, userId, seq);
    }
}
