package com.linkchat.ws;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkchat.message.dto.SendMessageResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class WsFrameFactory {

    private final ObjectMapper objectMapper;

    public ObjectNode hello(long userId) {
        ObjectNode frame = objectMapper.createObjectNode();
        frame.put("type", "HELLO");
        ObjectNode data = frame.putObject("data");
        data.put("userId", String.valueOf(userId));
        data.put("serverTime", System.currentTimeMillis());
        return frame;
    }

    public ObjectNode pong() {
        ObjectNode frame = objectMapper.createObjectNode();
        frame.put("type", "PONG");
        frame.put("data", objectMapper.createObjectNode().put("serverTime", System.currentTimeMillis()));
        return frame;
    }

    public ObjectNode error(String code, String message, String clientMsgId) {
        ObjectNode frame = objectMapper.createObjectNode();
        frame.put("type", "ERROR");
        ObjectNode data = frame.putObject("data");
        data.put("code", code == null ? "ERROR" : code);
        data.put("message", message == null ? "error" : message);
        if (clientMsgId != null) {
            data.put("clientMsgId", clientMsgId);
        }
        return frame;
    }

    public ObjectNode sendAck(SendMessageResponse response) {
        ObjectNode frame = objectMapper.createObjectNode();
        frame.put("type", "SEND_ACK");
        ObjectNode data = frame.putObject("data");
        data.put("clientMsgId", response.getClientMsgId());
        data.put("messageId", String.valueOf(response.getMessageId()));
        data.put("conversationId", String.valueOf(response.getConversationId()));
        data.put("seq", response.getSeq());
        data.put("timestamp", response.getTimestamp());
        return frame;
    }

    public ObjectNode notify(long conversationId, long latestSeq) {
        ObjectNode frame = objectMapper.createObjectNode();
        frame.put("type", "NOTIFY");
        ObjectNode data = frame.putObject("data");
        data.put("conversationId", String.valueOf(conversationId));
        data.put("latestSeq", latestSeq);
        return frame;
    }

    public ObjectNode receipt(long conversationId, long readerId, long lastReadSeq) {
        ObjectNode frame = objectMapper.createObjectNode();
        frame.put("type", "RECEIPT");
        ObjectNode data = frame.putObject("data");
        data.put("conversationId", String.valueOf(conversationId));
        data.put("userId", String.valueOf(readerId));
        data.put("lastReadSeq", lastReadSeq);
        return frame;
    }
}
