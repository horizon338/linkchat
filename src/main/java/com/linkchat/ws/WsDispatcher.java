package com.linkchat.ws;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkchat.message.MessageService;
import com.linkchat.message.MessageStatusService;
import com.linkchat.message.dto.SendMessageRequest;
import com.linkchat.read.ReadService;
import com.linkchat.ws.dto.ClientFrame;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class WsDispatcher {

    private final MessageService messageService;
    private final MessageStatusService messageStatusService;
    private final ReadService readService;
    private final WsFrameFactory frames;

    public void dispatch(WsConnection connection, ClientFrame frame) {
        if (frame == null || frame.getType() == null) {
            connection.sendFrame(frames.error("BAD_FRAME", "frame type is required", null));
            return;
        }
        switch (frame.getType()) {
            case "PING" -> connection.sendFrame(frames.pong());
            case "SEND" -> handleSend(connection, frame.getData());
            case "ACK" -> handleAck(connection, frame.getData());
            case "READ" -> handleRead(connection, frame.getData());
            default -> connection.sendFrame(frames.error("UNKNOWN_TYPE",
                    "unknown frame type: " + frame.getType(), null));
        }
    }

    private void handleSend(WsConnection connection, JsonNode data) {
        if (data == null || !data.hasNonNull("conversationId")) {
            connection.sendFrame(frames.error("BAD_FRAME", "conversationId is required", null));
            return;
        }
        long conversationId = data.get("conversationId").asLong();
        String clientMsgId = data.hasNonNull("clientMsgId") ? data.get("clientMsgId").asText() : null;

        SendMessageRequest request = new SendMessageRequest();
        request.setClientMsgId(clientMsgId);
        request.setType(data.hasNonNull("type") ? data.get("type").asText() : "TEXT");
        request.setContent(data.hasNonNull("content") ? data.get("content").asText() : "");
        request.setFileId(data.hasNonNull("fileId") ? data.get("fileId").asLong() : null);
        request.setExtra(data.get("extra"));

        try {
            messageService.sendAsync(connection.userId(), conversationId, request)
                    .whenComplete((response, throwable) -> {
                        if (throwable != null) {
                            connection.sendFrame(frames.error("SEND_FAILED", rootMessage(throwable), clientMsgId));
                        } else {
                            connection.sendFrame(frames.sendAck(response));
                        }
                    });
        } catch (Exception e) {
            connection.sendFrame(frames.error("SEND_FAILED", rootMessage(e), clientMsgId));
        }
    }

    private void handleAck(WsConnection connection, JsonNode data) {
        if (data == null || data.get("ids") == null || !data.get("ids").isArray()) {
            return;
        }
        List<String> ids = new ArrayList<>();
        for (JsonNode id : data.get("ids")) {
            ids.add(id.asText());
        }
        if (ids.isEmpty()) {
            return;
        }
        for (WsConnection.Pending pending : connection.ack(ids)) {
            try {
                messageStatusService.markDelivered(pending.conversationId(), pending.messageId());
            } catch (Exception e) {
                log.debug("mark delivered failed msg={}", pending.messageId(), e);
            }
        }
    }

    private void handleRead(WsConnection connection, JsonNode data) {
        if (data == null || !data.hasNonNull("conversationId") || !data.hasNonNull("lastReadSeq")) {
            connection.sendFrame(frames.error("BAD_FRAME", "conversationId and lastReadSeq are required", null));
            return;
        }
        try {
            readService.advanceRead(connection.userId(),
                    data.get("conversationId").asLong(), data.get("lastReadSeq").asLong());
        } catch (Exception e) {
            connection.sendFrame(frames.error("READ_FAILED", rootMessage(e), null));
        }
    }

    private static String rootMessage(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current.getMessage() == null ? current.getClass().getSimpleName() : current.getMessage();
    }
}
