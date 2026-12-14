package com.linkchat.message;

import com.linkchat.config.LinkChatProperties;
import com.linkchat.conversation.ConversationService;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.metrics.ImMetrics;
import com.linkchat.ws.WsConnection;
import com.linkchat.ws.WsConnectionRegistry;
import com.linkchat.ws.WsFrameFactory;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Set;

/**
 * Push/pull coordination. A room is pushed in full when its recent message
 * rate and online member count are low; otherwise only a sequence notification
 * is sent and clients pull the delta themselves. This avoids fan-out write
 * amplification on hot conversations.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageDispatchService {

    private final WsConnectionRegistry registry;
    private final WsFrameFactory frames;
    private final ConversationService conversationService;
    private final MessageCacheService messageCacheService;
    private final LinkChatProperties properties;
    private final ImMetrics metrics;

    public void dispatch(long conversationId, List<MessageVO> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        try {
            Set<Long> members = conversationService.memberIds(conversationId);
            long rate = messageCacheService.messageRate(conversationId);
            int online = registry.onlineMemberCount(members);
            boolean pullMode = rate >= properties.getPush().getRateThreshold()
                    || online >= properties.getPush().getOnlineThreshold()
                    || rate * online >= properties.getPush().getLoadProductThreshold();
            long latestSeq = messages.get(messages.size() - 1).getSeq();

            if (pullMode) {
                metrics.push("notify");
                for (long memberId : members) {
                    for (WsConnection connection : registry.userConnections(memberId)) {
                        connection.sendFrame(frames.notify(conversationId, latestSeq));
                    }
                }
            } else {
                metrics.push("full");
                for (MessageVO message : messages) {
                    for (long memberId : members) {
                        if (memberId == message.getSenderId()) {
                            continue;
                        }
                        for (WsConnection connection : registry.userConnections(memberId)) {
                            connection.pushMessage(message);
                        }
                    }
                }
            }
        } catch (Exception e) {
            // Push is best-effort: persisted messages are always recoverable via sync.
            log.warn("dispatch failed conversation={}", conversationId, e);
        }
    }

    public void pushReceipt(long userId, long conversationId, long readerId, long lastReadSeq) {
        for (WsConnection connection : registry.userConnections(userId)) {
            connection.sendFrame(frames.receipt(conversationId, readerId, lastReadSeq));
        }
    }
}
