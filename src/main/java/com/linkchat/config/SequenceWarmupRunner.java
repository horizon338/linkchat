package com.linkchat.config;

import com.linkchat.conversation.Conversation;
import com.linkchat.conversation.ConversationMapper;
import com.linkchat.message.MessageCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Re-seeds per-conversation sequence counters after a Redis restart. Lazy
 * initialisation in MessageCacheService remains the safety net for keys that
 * appear while the application is running.
 */
@Slf4j
@Component
@Order(100)
@RequiredArgsConstructor
public class SequenceWarmupRunner implements ApplicationRunner {

    private final ConversationMapper conversationMapper;
    private final MessageCacheService messageCacheService;

    @Override
    public void run(ApplicationArguments args) {
        try {
            List<Conversation> conversations = conversationMapper.selectList(null);
            for (Conversation conversation : conversations) {
                long lastSeq = conversation.getLastSeq() == null ? 0L : conversation.getLastSeq();
                messageCacheService.warmUpSequence(conversation.getId(), lastSeq);
            }
            log.info("warmed sequence counters for {} conversations", conversations.size());
        } catch (Exception e) {
            log.warn("sequence warmup failed: {}", e.getMessage());
        }
    }
}
