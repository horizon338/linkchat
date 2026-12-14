package com.linkchat.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "linkchat")
public class LinkChatProperties {

    private Jwt jwt = new Jwt();
    private Push push = new Push();
    private Ws ws = new Ws();
    private File file = new File();
    private Ai ai = new Ai();
    private Demo demo = new Demo();

    @Data
    public static class Jwt {
        private String secret = "linkchat-dev-secret-please-change-0123456789abcdef";
        private long expireHours = 168;
    }

    @Data
    public static class Push {
        /** messages in a conversation within 60 seconds that triggers pull mode */
        private long rateThreshold = 200;
        /** online members in a conversation that triggers pull mode */
        private int onlineThreshold = 500;
        /** rate * online product threshold */
        private long loadProductThreshold = 100_000;
        private int cacheMaxMessages = 1000;
    }

    @Data
    public static class Ws {
        private int batchMaxMessages = 50;
        private int batchMaxBytes = 64 * 1024;
        private int batchFlushIntervalMs = 100;
        private int ackTimeoutMs = 5000;
        private int ackMaxRetries = 3;
        private int heartbeatTimeoutSeconds = 90;
        private int flushTickMs = 20;
    }

    @Data
    public static class File {
        private String endpoint = "http://localhost:9000";
        private String publicEndpoint = "http://localhost:9000";
        private String region = "us-east-1";
        private String accessKey = "minioadmin";
        private String secretKey = "minioadmin123";
        private String bucket = "linkchat";
        private int presignExpiryMinutes = 30;
        private long chunkSize = 5 * 1024 * 1024;
        private long maxFileSize = 500L * 1024 * 1024;
        private int maxParts = 1000;
        private int orphanTtlHours = 6;
    }

    @Data
    public static class Ai {
        private String assistantUsername = "ai";
        private int grpcPort = 9090;
    }

    @Data
    public static class Demo {
        private boolean seedUsers = true;
        private boolean seedConversations = true;
    }
}
