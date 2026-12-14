package com.linkchat.message;

import com.linkchat.common.api.ApiResponse;
import com.linkchat.common.web.AuthInterceptor;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.message.dto.SendMessageRequest;
import com.linkchat.message.dto.SendMessageResponse;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.concurrent.TimeUnit;

@RestController
@RequiredArgsConstructor
public class MessageController {

    private final MessageService messageService;
    private final MessageQueryService messageQueryService;

    @PostMapping("/api/conversations/{conversationId}/messages")
    public ApiResponse<SendMessageResponse> send(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable Long conversationId,
            @Valid @RequestBody SendMessageRequest request) throws Exception {
        return ApiResponse.ok(messageService.sendAsync(userId, conversationId, request)
                .get(5, TimeUnit.SECONDS));
    }

    @GetMapping("/api/conversations/{conversationId}/messages")
    public ApiResponse<List<MessageVO>> list(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable Long conversationId,
            @RequestParam(defaultValue = "0") long afterSeq,
            @RequestParam(defaultValue = "50") int limit) {
        return ApiResponse.ok(messageQueryService.fetch(userId, conversationId, afterSeq, limit));
    }
}
