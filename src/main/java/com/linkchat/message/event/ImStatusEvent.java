package com.linkchat.message.event;

import java.util.List;

public record ImStatusEvent(long conversationId, List<StatusUpdate> statuses) {

    public record StatusUpdate(String messageId, String status) {
    }
}
