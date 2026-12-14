package com.linkchat.ws;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkchat.config.LinkChatProperties;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.metrics.ImMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One WebSocket connection with:
 * - connection-level batching (messages, bytes, or wait-time thresholds),
 * - a pending map for unacknowledged pushes with timeout retransmission,
 * - app-level heartbeat tracking.
 */
@Slf4j
public class WsConnection {

    private record Outbound(boolean push, ObjectNode node, int bytes, int attempts) {
    }

    public record Pending(long messageId, long conversationId, ObjectNode node, int attempts, long sentAt) {
    }

    private final String id = UUID.randomUUID().toString();
    private final WebSocketSession session;
    private final long userId;
    private final LinkChatProperties.Ws props;
    private final ObjectMapper objectMapper;
    private final ImMetrics metrics;

    private final Deque<Outbound> outbound = new ConcurrentLinkedDeque<>();
    private final Map<String, Pending> pending = new ConcurrentHashMap<>();
    private final AtomicInteger queuedBytes = new AtomicInteger();
    private final AtomicBoolean flushing = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    private volatile long lastEnqueueAt;
    private volatile long lastActiveAt = System.currentTimeMillis();

    public WsConnection(WebSocketSession session, long userId, LinkChatProperties.Ws props,
                        ObjectMapper objectMapper, ImMetrics metrics) {
        this.session = session;
        this.userId = userId;
        this.props = props;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    public String id() {
        return id;
    }

    public long userId() {
        return userId;
    }

    public void touch() {
        lastActiveAt = System.currentTimeMillis();
    }

    public boolean isIdle(long now, int timeoutSeconds) {
        return now - lastActiveAt > timeoutSeconds * 1000L;
    }

    public boolean isClosed() {
        return closed.get();
    }

    public void sendFrame(ObjectNode frame) {
        if (closed.get()) {
            return;
        }
        int bytes = frame.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        outbound.add(new Outbound(false, frame, bytes, 0));
        queuedBytes.addAndGet(bytes);
        lastEnqueueAt = System.currentTimeMillis();
    }

    public void pushMessage(MessageVO message) {
        pushNode(objectMapper.valueToTree(message), 1);
    }

    private void pushNode(ObjectNode node, int attempts) {
        if (closed.get()) {
            return;
        }
        int bytes = node.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        outbound.add(new Outbound(true, node, bytes, attempts));
        queuedBytes.addAndGet(bytes);
        lastEnqueueAt = System.currentTimeMillis();
    }

    public boolean needsFlush(long now) {
        if (closed.get() || outbound.isEmpty()) {
            return false;
        }
        return outbound.size() >= props.getBatchMaxMessages()
                || queuedBytes.get() >= props.getBatchMaxBytes()
                || now - lastEnqueueAt >= props.getBatchFlushIntervalMs();
    }

    /**
     * Drain up to the batch limits and send as few WebSocket frames as
     * possible. Only the flush loop calls this, so session writes stay
     * single-threaded.
     */
    public void flush() {
        if (closed.get() || !flushing.compareAndSet(false, true)) {
            return;
        }
        try {
            List<Outbound> batch = new ArrayList<>();
            int bytes = 0;
            while (!outbound.isEmpty() && batch.size() < props.getBatchMaxMessages()) {
                Outbound head = outbound.peek();
                if (!batch.isEmpty() && bytes + head.bytes() > props.getBatchMaxBytes()) {
                    break;
                }
                outbound.poll();
                queuedBytes.addAndGet(-head.bytes());
                batch.add(head);
                bytes += head.bytes();
            }
            if (batch.isEmpty()) {
                return;
            }

            List<Outbound> pushes = new ArrayList<>();
            for (Outbound item : batch) {
                if (item.push()) {
                    pushes.add(item);
                }
            }
            if (!pushes.isEmpty()) {
                ObjectNode frame = objectMapper.createObjectNode();
                frame.put("type", "PUSH");
                var messages = frame.putObject("data").putArray("messages");
                for (Outbound item : pushes) {
                    messages.add(item.node());
                }
                session.sendMessage(new TextMessage(frame.toString()));
                long now = System.currentTimeMillis();
                for (Outbound item : pushes) {
                    String messageId = item.node().path("id").asText();
                    pending.put(messageId, new Pending(
                            Long.parseLong(messageId),
                            item.node().path("conversationId").asLong(),
                            item.node(),
                            item.attempts(),
                            now));
                }
                metrics.wsPushed(pushes.size());
            }
            for (Outbound item : batch) {
                if (!item.push()) {
                    session.sendMessage(new TextMessage(item.node().toString()));
                }
            }
        } catch (Exception e) {
            log.debug("ws send failed, closing connection user={}", userId, e);
            close();
        } finally {
            flushing.set(false);
        }
    }

    public List<Pending> ack(List<String> messageIds) {
        List<Pending> acked = new ArrayList<>(messageIds.size());
        for (String messageId : messageIds) {
            Pending removed = pending.remove(messageId);
            if (removed != null) {
                acked.add(removed);
            }
        }
        return acked;
    }

    public void retryExpired(long now) {
        if (closed.get() || pending.isEmpty()) {
            return;
        }
        for (Map.Entry<String, Pending> entry : pending.entrySet()) {
            Pending value = entry.getValue();
            if (now - value.sentAt() < props.getAckTimeoutMs()) {
                continue;
            }
            if (!pending.remove(entry.getKey(), value)) {
                continue;
            }
            if (value.attempts() > props.getAckMaxRetries()) {
                metrics.wsAckDropped();
                log.debug("drop unacked message {} user={}", entry.getKey(), userId);
            } else {
                metrics.wsAckRetry();
                pushNode(value.node(), value.attempts() + 1);
            }
        }
    }

    public int pendingCount() {
        return pending.size();
    }

    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        outbound.clear();
        pending.clear();
        try {
            if (session.isOpen()) {
                session.close(CloseStatus.NORMAL);
            }
        } catch (Exception ignored) {
        }
    }
}
