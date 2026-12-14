package com.linkchat.message;

import com.linkchat.common.redis.RedisKeys;
import com.linkchat.common.util.JsonUtils;
import com.linkchat.config.LinkChatProperties;
import com.linkchat.conversation.Conversation;
import com.linkchat.conversation.ConversationMapper;
import com.linkchat.message.dto.MessageVO;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Per-conversation sequence allocation, latest-seq tracking and a bounded
 * message cache used by pull / sync. All values are plain JSON strings so the
 * cache can be read by any node without class coupling.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageCacheService {

    private static final DefaultRedisScript<Long> INCR_IF_EXISTS = new DefaultRedisScript<>(
            "if redis.call('exists', KEYS[1]) == 1 then return redis.call('incr', KEYS[1]) else return -1 end",
            Long.class);

    private static final DefaultRedisScript<Long> SET_IF_ABSENT = new DefaultRedisScript<>(
            "if redis.call('exists', KEYS[1]) == 0 then redis.call('set', KEYS[1], ARGV[1]); return 1 else return 0 end",
            Long.class);

    private static final DefaultRedisScript<Long> UPDATE_MAX = new DefaultRedisScript<>(
            "local cur = tonumber(redis.call('get', KEYS[1]) or '0'); " +
                    "local v = tonumber(ARGV[1]); " +
                    "if v > cur then redis.call('set', KEYS[1], ARGV[1]); redis.call('expire', KEYS[1], ARGV[2]); end; " +
                    "return 1",
            Long.class);

    private final StringRedisTemplate redis;
    private final JsonUtils json;
    private final MessageMapper messageMapper;
    private final ConversationMapper conversationMapper;
    private final LinkChatProperties properties;

    private final Object[] locks = createLocks(256);

    private static Object[] createLocks(int size) {
        Object[] locks = new Object[size];
        for (int i = 0; i < size; i++) {
            locks[i] = new Object();
        }
        return locks;
    }

    /**
     * Allocate the next conversation-local sequence. The Lua script refuses to
     * increment an uninitialized counter, so a Redis restart cannot silently
     * reset sequences; initialisation reads MAX(seq) from MySQL once.
     */
    public long nextSeq(long conversationId) {
        String key = RedisKeys.convSeq(conversationId);
        for (int attempt = 0; attempt < 5; attempt++) {
            Long value = redis.execute(INCR_IF_EXISTS, Collections.singletonList(key));
            if (value != null && value >= 0) {
                return value;
            }
            synchronized (locks[(int) Math.floorMod(conversationId, locks.length)]) {
                Long again = redis.execute(INCR_IF_EXISTS, Collections.singletonList(key));
                if (again != null && again >= 0) {
                    return again;
                }
                long dbMax = messageMapper.selectMaxSeq(conversationId);
                redis.execute(SET_IF_ABSENT, Collections.singletonList(key), String.valueOf(dbMax));
            }
        }
        throw new IllegalStateException("failed to initialize sequence for conversation " + conversationId);
    }

    public void warmUpSequence(long conversationId, long lastSeq) {
        String key = RedisKeys.convSeq(conversationId);
        redis.execute(SET_IF_ABSENT, Collections.singletonList(key), String.valueOf(lastSeq));
        redis.execute(SET_IF_ABSENT, Collections.singletonList(RedisKeys.convLastSeq(conversationId)),
                String.valueOf(lastSeq));
    }

    public long getLastSeq(long conversationId) {
        String key = RedisKeys.convLastSeq(conversationId);
        String value = redis.opsForValue().get(key);
        if (value != null) {
            return Long.parseLong(value);
        }
        Conversation conversation = conversationMapper.selectById(conversationId);
        long seq = conversation == null || conversation.getLastSeq() == null ? 0L : conversation.getLastSeq();
        redis.opsForValue().set(key, String.valueOf(seq), Duration.ofDays(7));
        if (conversation != null) {
            warmUpSequence(conversationId, seq);
        }
        return seq;
    }

    public void updateLastSeq(long conversationId, long seq) {
        redis.execute(UPDATE_MAX,
                Collections.singletonList(RedisKeys.convLastSeq(conversationId)),
                String.valueOf(seq), String.valueOf(Duration.ofDays(7).toSeconds()));
    }

    public void cacheMessage(MessageVO message) {
        String key = RedisKeys.convMessages(message.getConversationId());
        // A seq maps to exactly one ZSET member. Status updates can change the
        // JSON payload, so evict any previous member with the same score first.
        redis.opsForZSet().removeRangeByScore(key, message.getSeq(), message.getSeq());
        redis.opsForZSet().add(key, json.toJson(message), message.getSeq());
        int max = properties.getPush().getCacheMaxMessages();
        redis.opsForZSet().removeRange(key, 0, -(max + 1L));
        redis.expire(key, Duration.ofHours(1));
        updateLastSeq(message.getConversationId(), message.getSeq());
    }

    public List<MessageVO> range(long conversationId, long afterSeq, int limit) {
        Set<String> raw = redis.opsForZSet().rangeByScore(
                RedisKeys.convMessages(conversationId),
                afterSeq + 1.0, Double.POSITIVE_INFINITY, 0, limit);
        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }
        // Defensive de-duplication by seq: older cache entries may contain the
        // same message serialized with an earlier status.
        Map<Long, MessageVO> bySeq = new LinkedHashMap<>();
        for (String value : raw) {
            try {
                MessageVO vo = json.fromJson(value, MessageVO.class);
                bySeq.put(vo.getSeq(), vo);
            } catch (Exception e) {
                log.warn("skip corrupted cached message conv={}", conversationId);
            }
        }
        return new ArrayList<>(bySeq.values());
    }

    public MessageVO lastMessage(long conversationId) {
        Set<String> raw = redis.opsForZSet().reverseRange(RedisKeys.convMessages(conversationId), 0, 0);
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        try {
            return json.fromJson(raw.iterator().next(), MessageVO.class);
        } catch (Exception e) {
            return null;
        }
    }

    /** messages seen in this conversation during the last 60 seconds */
    public long messageRate(long conversationId) {
        long bucket = System.currentTimeMillis() / 10_000L;
        List<String> keys = new ArrayList<>(6);
        for (int i = 0; i < 6; i++) {
            keys.add(RedisKeys.convRateBucket(conversationId, bucket - i));
        }
        List<String> values = redis.opsForValue().multiGet(keys);
        if (values == null) {
            return 0L;
        }
        long sum = 0L;
        for (String value : values) {
            if (value != null) {
                try {
                    sum += Long.parseLong(value);
                } catch (NumberFormatException ignored) {
                }
            }
        }
        return sum;
    }

    public void incrMessageRate(long conversationId) {
        long bucket = System.currentTimeMillis() / 10_000L;
        String key = RedisKeys.convRateBucket(conversationId, bucket);
        redis.opsForValue().increment(key);
        redis.expire(key, Duration.ofSeconds(120));
    }
}
