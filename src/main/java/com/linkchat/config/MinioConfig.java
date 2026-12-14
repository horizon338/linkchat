package com.linkchat.config;

import io.minio.MinioClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MinioConfig {

    /** internal client: bucket administration and server-side compose */
    @Bean("minioClient")
    public MinioClient minioClient(LinkChatProperties properties) {
        LinkChatProperties.File file = properties.getFile();
        return MinioClient.builder()
                .endpoint(file.getEndpoint())
                .region(file.getRegion())
                .credentials(file.getAccessKey(), file.getSecretKey())
                .build();
    }

    /**
     * client used only to sign URLs. It is configured with the browser-facing
     * endpoint so presigned URLs remain valid for clients outside Docker.
     */
    @Bean("publicMinioClient")
    public MinioClient publicMinioClient(LinkChatProperties properties) {
        LinkChatProperties.File file = properties.getFile();
        return MinioClient.builder()
                .endpoint(file.getPublicEndpoint())
                .region(file.getRegion())
                .credentials(file.getAccessKey(), file.getSecretKey())
                .build();
    }
}
