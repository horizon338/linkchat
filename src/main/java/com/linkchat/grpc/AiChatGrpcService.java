package com.linkchat.grpc;

import com.linkchat.common.api.ApiException;
import com.linkchat.config.LinkChatProperties;
import com.linkchat.conversation.ConversationService;
import com.linkchat.grpc.proto.AiChatServiceGrpc;
import com.linkchat.grpc.proto.ChatMessage;
import com.linkchat.grpc.proto.ChatMessageEvent;
import com.linkchat.grpc.proto.GetRecentMessagesRequest;
import com.linkchat.grpc.proto.GetRecentMessagesResponse;
import com.linkchat.grpc.proto.SendAiMessageRequest;
import com.linkchat.grpc.proto.SendAiMessageResponse;
import com.linkchat.grpc.proto.WatchMessagesRequest;
import com.linkchat.message.MessageCacheService;
import com.linkchat.message.MessageService;
import com.linkchat.message.dto.SendMessageRequest;
import com.linkchat.message.dto.SendMessageResponse;
import com.linkchat.user.UserService;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * gRPC facade for the room AI assistant. The assistant is a normal conversation
 * member: reads go through membership checks, writes go through the same
 * seq/Kafka/persistence pipeline as user messages.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AiChatGrpcService extends AiChatServiceGrpc.AiChatServiceImplBase {

    private static final String BASE_SELECT = """
            SELECT m.id, m.conversation_id, m.seq, m.sender_id, m.type, m.content, m.created_at,
                   u.nickname
            FROM im_message m
            LEFT JOIN im_user u ON u.id = m.sender_id
            """;

    private final ConversationService conversationService;
    private final MessageService messageService;
    private final MessageCacheService messageCacheService;
    private final UserService userService;
    private final LinkChatProperties properties;
    private final JdbcTemplate jdbc;

    private volatile Long assistantId;

    @Override
    public void getRecentMessages(GetRecentMessagesRequest request,
                                  StreamObserver<GetRecentMessagesResponse> responseObserver) {
        try {
            conversationService.assertMember(request.getConversationId(), assistantId());
            int limit = request.getLimit() <= 0 ? 30 : Math.min(request.getLimit(), 200);
            List<ChatMessage> messages = new ArrayList<>(jdbc.query(
                    BASE_SELECT + " WHERE m.conversation_id = ? ORDER BY m.seq DESC LIMIT ?",
                    (rs, rowNum) -> mapRow(rs), request.getConversationId(), limit));
            Collections.reverse(messages);
            responseObserver.onNext(GetRecentMessagesResponse.newBuilder()
                    .addAllMessages(messages)
                    .setLatestSeq(messageCacheService.getLastSeq(request.getConversationId()))
                    .build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(toStatus(e).asRuntimeException());
        }
    }

    @Override
    public void sendMessage(SendAiMessageRequest request,
                            StreamObserver<SendAiMessageResponse> responseObserver) {
        try {
            long assistant = assistantId();
            String content = request.getContent();
            if (content == null || content.isBlank()) {
                throw ApiException.badRequest("content is required");
            }
            SendMessageRequest sendRequest = new SendMessageRequest();
            sendRequest.setContent(content);
            sendRequest.setType(request.getType() == null || request.getType().isBlank()
                    ? "TEXT" : request.getType());
            sendRequest.setClientMsgId(request.getClientMsgId() == null || request.getClientMsgId().isBlank()
                    ? UUID.randomUUID().toString().replace("-", "") : request.getClientMsgId());
            SendMessageResponse response = messageService.sendAsync(assistant, request.getConversationId(), sendRequest)
                    .get(5, TimeUnit.SECONDS);
            responseObserver.onNext(SendAiMessageResponse.newBuilder()
                    .setMessageId(response.getMessageId())
                    .setSeq(response.getSeq())
                    .setStatus("SENT")
                    .build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(toStatus(e).asRuntimeException());
        }
    }

    @Override
    public void watchMessages(WatchMessagesRequest request,
                              StreamObserver<ChatMessageEvent> responseObserver) {
        if (!(responseObserver instanceof ServerCallStreamObserver<ChatMessageEvent> observer)) {
            responseObserver.onError(Status.INTERNAL.withDescription("unsupported observer").asRuntimeException());
            return;
        }
        AtomicBoolean cancelled = new AtomicBoolean(false);
        observer.setOnCancelHandler(() -> cancelled.set(true));
        try {
            conversationService.assertMember(request.getConversationId(), assistantId());
            long cursor = Math.max(0L, request.getAfterSeq());
            while (!cancelled.get() && !observer.isCancelled()) {
                List<ChatMessage> messages = jdbc.query(
                        BASE_SELECT + " WHERE m.conversation_id = ? AND m.seq > ? ORDER BY m.seq ASC LIMIT 100",
                        (rs, rowNum) -> mapRow(rs), request.getConversationId(), cursor);
                for (ChatMessage message : messages) {
                    observer.onNext(ChatMessageEvent.newBuilder().setMessage(message).build());
                    cursor = message.getSeq();
                }
                if (messages.isEmpty()) {
                    Thread.sleep(500L);
                }
            }
            observer.onCompleted();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            observer.onError(Status.CANCELLED.withDescription("interrupted").asRuntimeException());
        } catch (Exception e) {
            observer.onError(toStatus(e).asRuntimeException());
        }
    }

    private ChatMessage mapRow(java.sql.ResultSet rs) throws java.sql.SQLException {
        return ChatMessage.newBuilder()
                .setId(rs.getLong("id"))
                .setConversationId(rs.getLong("conversation_id"))
                .setSeq(rs.getLong("seq"))
                .setSenderId(rs.getLong("sender_id"))
                .setSenderNickname(rs.getString("nickname") == null ? "" : rs.getString("nickname"))
                .setType(rs.getString("type"))
                .setContent(rs.getString("content") == null ? "" : rs.getString("content"))
                .setCreatedAt(rs.getTimestamp("created_at") == null ? 0L : rs.getTimestamp("created_at").getTime())
                .build();
    }

    private long assistantId() {
        Long id = assistantId;
        if (id == null) {
            synchronized (this) {
                if (assistantId == null) {
                    assistantId = userService.findByUsername(properties.getAi().getAssistantUsername())
                            .orElseThrow(() -> ApiException.internal("AI assistant user is not configured"))
                            .getId();
                }
                id = assistantId;
            }
        }
        return id;
    }

    private Status toStatus(Exception e) {
        if (e instanceof ApiException api) {
            return switch (api.getCode()) {
                case 400 -> Status.INVALID_ARGUMENT.withDescription(api.getMessage());
                case 401 -> Status.UNAUTHENTICATED.withDescription(api.getMessage());
                case 403 -> Status.PERMISSION_DENIED.withDescription(api.getMessage());
                case 404 -> Status.NOT_FOUND.withDescription(api.getMessage());
                case 409 -> Status.ALREADY_EXISTS.withDescription(api.getMessage());
                case 503 -> Status.UNAVAILABLE.withDescription(api.getMessage());
                default -> Status.INTERNAL.withDescription(api.getMessage());
            };
        }
        log.warn("grpc call failed", e);
        return Status.INTERNAL.withDescription("internal error");
    }
}
