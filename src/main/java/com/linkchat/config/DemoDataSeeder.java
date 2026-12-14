package com.linkchat.config;

import com.linkchat.conversation.ConversationService;
import com.linkchat.user.User;
import com.linkchat.user.UserService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@Order(10)
@RequiredArgsConstructor
public class DemoDataSeeder implements ApplicationRunner {

    private final LinkChatProperties properties;
    private final UserService userService;
    private final ConversationService conversationService;

    @Override
    public void run(ApplicationArguments args) {
        if (!properties.getDemo().isSeedUsers()) {
            return;
        }
        try {
            User alice = userService.ensureUser("alice", "123456", "Alice");
            User bob = userService.ensureUser("bob", "123456", "Bob");
            User ai = userService.ensureUser(properties.getAi().getAssistantUsername(), "123456", "LinkChat AI");

            if (properties.getDemo().isSeedConversations()) {
                conversationService.createSingle(alice.getId(), bob.getId());
                if (conversationService.findGroup(alice.getId(), "LinkChat 体验群").isEmpty()) {
                    conversationService.createGroup(alice.getId(), "LinkChat 体验群",
                            List.of(bob.getId(), ai.getId()));
                }
            }
            log.info("demo users ready: alice/123456, bob/123456, ai/123456");
        } catch (Exception e) {
            log.warn("demo data seeding skipped: {}", e.getMessage());
        }
    }
}
