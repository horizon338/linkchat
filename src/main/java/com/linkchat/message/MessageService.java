package com.linkchat.message;

import com.linkchat.common.api.ApiException;
import com.linkchat.common.redis.RedisKeys;
import com.linkchat.common.util.HashUtils;
import com.linkchat.common.util.JsonUtils;
import com.linkchat.common.util.SnowflakeIdGenerator;
import com.linkchat.conversation.ConversationService;
import com.linkchat.file.FileService;
import com.linkchat.kafka.Topics;
import com.linkchat.message.dto.SendMessageRequest;
import com.linkchat.message.dto.SendMessageResponse;
import com.linkchat.message.event.ImMessageEvent;
import com.linkchat.metrics.ImMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Send path: validate membership, allocate seq, publish to Kafka, and only then
 * acknowledge the sender. Publish is asynchronous (pipelines many sends); the
 * ack fires from the producer callback once the broker has the record.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageService {

    private final ConversationService conversationService;
    private final MessageCacheService messageCacheService;
    private final MessageStatusService messageStatusService;
    private final FileService fileService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final SnowflakeIdGenerator idGenerator;
    private final JsonUtils json;
    private final StringRedisTemplate redis;
    private final ImMetrics metrics;

    public CompletableFuture<SendMessageResponse> sendAsync(long senderId, long conversationId,
                                                            SendMessageRequest request) {
        conversationService.assertMember(conversationId, senderId);

        String type = request.getType() == null || request.getType().isBlank()
                ? "TEXT" : request.getType().toUpperCase(Locale.ROOT);
        if (!Set.of("TEXT", "IMAGE", "FILE", "SYSTEM").contains(type)) {
            throw ApiException.badRequest("unsupported message type");
        }
        String content = request.getContent() == null ? "" : request.getContent();
        if (content.length() > 8000) {
            throw ApiException.badRequest("content is too long");
        }
        if ("TEXT".equals(type) && content.isBlank()) {
            throw ApiException.badRequest("content is required");
        }
        if (("IMAGE".equals(type) || "FILE".equals(type)) && request.getFileId() == null) {
            throw ApiException.badRequest("fileId is required for " + type + " messages");
        }
        if (request.getFileId() != null) {
            fileService.validateAttachment(request.getFileId(), senderId);
        }

        String providedClientMsgId = request.getClientMsgId();
        String clientMsgId = providedClientMsgId == null || providedClientMsgId.isBlank()
                ? UUID.randomUUID().toString().replace("-", "")
                : providedClientMsgId;
        if (clientMsgId.length() > 64) {
            throw ApiException.badRequest("clientMsgId is too long");
        }

        String dedupKey = RedisKeys.dedupAck(senderId, clientMsgId);
        String cachedAck = redis.opsForValue().get(dedupKey);
        if (cachedAck != null) {
            metrics.dedupHit();
            return CompletableFuture.completedFuture(json.fromJson(cachedAck, SendMessageResponse.class));
        }

        long seq = messageCacheService.nextSeq(conversationId);
        long messageId = idGenerator.nextId();
        long now = System.currentTimeMillis();
        String requestHash = HashUtils.sha256Hex(senderId + "|" + clientMsgId);
        String extra = request.getExtra() == null || request.getExtra().isNull()
                ? null : request.getExtra().toString();

        ImMessageEvent event = new ImMessageEvent(messageId, conversationId, seq, senderId,
                clientMsgId, requestHash, type, content, request.getFileId(), extra, now);
        messageStatusService.markSending(conversationId, messageId);

        long start = System.nanoTime();
        CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> publish;
        try {
            publish = kafkaTemplate.send(Topics.MESSAGE, String.valueOf(conversationId), json.toJson(event));
        } catch (Exception e) {
            messageStatusService.clear(conversationId, messageId);
            throw ApiException.internal("failed to publish message");
        }

        return publish.handle((result, throwable) -> {
            if (throwable != null) {
                log.warn("publish failed conv={} message={}", conversationId, messageId, throwable);
                messageStatusService.clear(conversationId, messageId);
                throw new CompletionException(new ApiException(503, "message publish failed, please retry"));
            }
            metrics.recordPublish(System.nanoTime() - start);
            try {
                messageCacheService.incrMessageRate(conversationId);
                messageCacheService.updateLastSeq(conversationId, seq);
            } catch (Exception e) {
                log.debug("redis post-publish update failed", e);
            }
            SendMessageResponse response = new SendMessageResponse(clientMsgId, messageId, seq, conversationId, now);
            try {
                redis.opsForValue().set(dedupKey, json.toJson(response), Duration.ofHours(1));
            } catch (Exception e) {
                log.debug("dedup ack cache failed", e);
            }
            return response;
        });
    }
}
