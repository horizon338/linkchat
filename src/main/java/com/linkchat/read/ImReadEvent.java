package com.linkchat.read;

public record ImReadEvent(
        long conversationId,
        long userId,
        long lastReadSeq,
        long timestamp
) {
}
