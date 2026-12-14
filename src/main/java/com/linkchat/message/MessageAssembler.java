package com.linkchat.message;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkchat.common.util.JsonUtils;
import com.linkchat.common.util.TimeUtils;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.message.event.ImMessageEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class MessageAssembler {

    private final JsonUtils json;

    public MessageVO fromEvent(ImMessageEvent event) {
        return MessageVO.builder()
                .id(event.messageId())
                .conversationId(event.conversationId())
                .seq(event.seq())
                .senderId(event.senderId())
                .clientMsgId(event.clientMsgId())
                .type(event.type())
                .content(event.content())
                .fileId(event.fileId())
                .extra(parseExtra(event.extra()))
                .createdAt(event.createdAt())
                .status("SENT")
                .build();
    }

    public MessageVO fromEntity(Message message) {
        return MessageVO.builder()
                .id(message.getId())
                .conversationId(message.getConversationId())
                .seq(message.getSeq())
                .senderId(message.getSenderId())
                .clientMsgId(message.getClientMsgId())
                .type(message.getType())
                .content(message.getContent())
                .fileId(message.getFileId())
                .extra(parseExtra(message.getExtra()))
                .createdAt(TimeUtils.epochMillis(message.getCreatedAt()))
                .status(message.getStatus())
                .build();
    }

    private JsonNode parseExtra(String extra) {
        if (extra == null || extra.isBlank()) {
            return null;
        }
        return json.readTree(extra);
    }
}
