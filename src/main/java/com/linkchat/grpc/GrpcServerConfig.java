package com.linkchat.grpc;

import com.linkchat.config.LinkChatProperties;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionService;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;

@Configuration
@RequiredArgsConstructor
public class GrpcServerConfig {

    private final LinkChatProperties properties;

    @Bean(destroyMethod = "shutdown")
    public Server grpcServer(AiChatGrpcService aiChatGrpcService) throws IOException {
        return ServerBuilder.forPort(properties.getAi().getGrpcPort())
                .addService(aiChatGrpcService)
                .addService(ProtoReflectionService.newInstance())
                .build()
                .start();
    }
}
