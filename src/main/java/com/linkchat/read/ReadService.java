package com.linkchat.read;

import com.linkchat.common.util.JsonUtils;
import com.linkchat.conversation.Conversation;
import com.linkchat.conversation.ConversationService;
import com.linkchat.kafka.Topics;
import com.linkchat.message.MessageCacheService;
import com.linkchat.message.MessageDispatchService;
import com.linkchat.metrics.ImMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;

/**
 * Read diffusion collapses per-message receipts into a per-user conversation
 * watermark. The watermark is written to Redis immediately, persisted through
 * Kafka, and only singles receive a receipt push (groups would broadcast).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ReadService {

    private final ConversationService conversationService;
    private final ReadStateStore readStateStore;
    private final MessageCacheService messageCacheService;
    private final MessageDispatchService dispatchService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonUtils json;
    private final ImMetrics metrics;

    public long advanceRead(long userId, long conversationId, long lastReadSeq) {
        conversationService.assertMember(conversationId, userId);
        long latest = messageCacheService.getLastSeq(conversationId);
        long target = Math.max(0L, Math.min(lastReadSeq, latest));
        long current = readStateStore.getReadSeq(conversationId, userId);
        if (target <= current) {
            return current;
        }
        readStateStore.setReadSeq(conversationId, userId, target);

        ImReadEvent event = new ImReadEvent(conversationId, userId, target, System.currentTimeMillis());
        try {
            kafkaTemplate.send(Topics.READ, String.valueOf(conversationId), json.toJson(event))
                    .get(3, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("read event publish failed, falling back to direct upsert conv={}", conversationId, e);
            metrics.readFallback();
            readStateStore.upsert(conversationId, userId, target);
        }

        Conversation conversation = conversationService.getById(conversationId);
        if (conversation.getType() == Conversation.TYPE_SINGLE) {
            for (Long memberId : conversationService.memberIds(conversationId)) {
                if (memberId != userId) {
                    dispatchService.pushReceipt(memberId, conversationId, userId, target);
                }
            }
        }
        return target;
    }

    public long currentReadSeq(long userId, long conversationId) {
        conversationService.assertMember(conversationId, userId);
        return readStateStore.getReadSeq(conversationId, userId);
    }
}
