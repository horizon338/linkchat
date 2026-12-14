package com.linkchat.ws;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkchat.config.LinkChatProperties;
import com.linkchat.metrics.ImMetrics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-process connection registry. Multi-node deployments would route cross-node
 * pushes through Redis pub/sub or a dedicated gateway layer; the push decision
 * and batching logic stays the same.
 */
@Component
@RequiredArgsConstructor
public class WsConnectionRegistry {

    private final Map<Long, ConcurrentHashMap<String, WsConnection>> connections = new ConcurrentHashMap<>();
    private final LinkChatProperties properties;
    private final ObjectMapper objectMapper;
    private final ImMetrics metrics;
    private final MeterRegistry meterRegistry;

    @PostConstruct
    void initGauge() {
        Gauge.builder("im_ws_connections", this, WsConnectionRegistry::totalConnections)
                .register(meterRegistry);
    }

    public WsConnection register(WebSocketSession session, long userId) {
        WsConnection connection = new WsConnection(session, userId, properties.getWs(), objectMapper, metrics);
        connections.computeIfAbsent(userId, key -> new ConcurrentHashMap<>())
                .put(connection.id(), connection);
        return connection;
    }

    public void remove(WsConnection connection) {
        ConcurrentHashMap<String, WsConnection> sessions = connections.get(connection.userId());
        if (sessions != null) {
            sessions.remove(connection.id());
            if (sessions.isEmpty()) {
                connections.remove(connection.userId(), sessions);
            }
        }
    }

    public Collection<WsConnection> userConnections(long userId) {
        ConcurrentHashMap<String, WsConnection> sessions = connections.get(userId);
        return sessions == null ? List.of() : new ArrayList<>(sessions.values());
    }

    /** number of distinct users among {@code userIds} that have at least one live connection */
    public int onlineMemberCount(Collection<Long> userIds) {
        int count = 0;
        for (Long userId : userIds) {
            ConcurrentHashMap<String, WsConnection> sessions = connections.get(userId);
            if (sessions != null && !sessions.isEmpty()) {
                count++;
            }
        }
        return count;
    }

    public Collection<WsConnection> all() {
        List<WsConnection> result = new ArrayList<>();
        for (ConcurrentHashMap<String, WsConnection> sessions : connections.values()) {
            result.addAll(sessions.values());
        }
        return result;
    }

    public int totalConnections() {
        int total = 0;
        for (ConcurrentHashMap<String, WsConnection> sessions : connections.values()) {
            total += sessions.size();
        }
        return total;
    }
}
