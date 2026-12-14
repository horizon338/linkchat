package com.linkchat.message.event;

/**
 * Kafka payload for im.message. Produced after a sequence number is allocated,
 * consumed by the session-level aggregator and persisted in batches.
 */
public record ImMessageEvent(
        long messageId,
        long conversationId,
        long seq,
        long senderId,
        String clientMsgId,
        String requestHash,
        String type,
        String content,
        Long fileId,
        String extra,
        long createdAt
) {
}
