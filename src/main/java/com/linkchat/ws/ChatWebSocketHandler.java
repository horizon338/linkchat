package com.linkchat.ws;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkchat.common.api.ApiException;
import com.linkchat.metrics.ImMetrics;
import com.linkchat.ws.dto.ClientFrame;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@Slf4j
@Component
@RequiredArgsConstructor
public class ChatWebSocketHandler extends TextWebSocketHandler {

    private static final String CONNECTION_ATTRIBUTE = "wsConnection";

    private final WsConnectionRegistry registry;
    private final WsDispatcher dispatcher;
    private final WsFrameFactory frames;
    private final ObjectMapper objectMapper;

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        Object attribute = session.getAttributes().get(WsAuthInterceptor.USER_ID_ATTRIBUTE);
        if (!(attribute instanceof Long userId)) {
            session.close(CloseStatus.NOT_ACCEPTABLE);
            return;
        }
        WebSocketSession decorated = new ConcurrentWebSocketSessionDecorator(session, 10_000, 1_048_576);
        WsConnection connection = registry.register(decorated, userId);
        session.getAttributes().put(CONNECTION_ATTRIBUTE, connection);
        connection.sendFrame(frames.hello(userId));
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        WsConnection connection = connection(session);
        if (connection == null) {
            return;
        }
        connection.touch();
        try {
            ClientFrame frame = objectMapper.readValue(message.getPayload(), ClientFrame.class);
            dispatcher.dispatch(connection, frame);
        } catch (ApiException e) {
            connection.sendFrame(frames.error(String.valueOf(e.getCode()), e.getMessage(), null));
        } catch (Exception e) {
            log.debug("bad ws frame user={}", connection.userId(), e);
            connection.sendFrame(frames.error("BAD_FRAME", "invalid frame", null));
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        WsConnection connection = connection(session);
        if (connection != null) {
            connection.close();
            registry.remove(connection);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        WsConnection connection = connection(session);
        if (connection != null) {
            connection.close();
            registry.remove(connection);
        }
    }

    private WsConnection connection(WebSocketSession session) {
        Object value = session.getAttributes().get(CONNECTION_ATTRIBUTE);
        return value instanceof WsConnection connection ? connection : null;
    }
}
