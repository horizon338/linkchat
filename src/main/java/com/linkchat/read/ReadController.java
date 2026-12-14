package com.linkchat.read;

import com.linkchat.common.api.ApiResponse;
import com.linkchat.common.web.AuthInterceptor;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class ReadController {

    private final ReadService readService;

    @PostMapping("/api/conversations/{conversationId}/read")
    public ApiResponse<ReadResponse> read(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable Long conversationId,
            @Valid @RequestBody ReadRequest request) {
        long seq = readService.advanceRead(userId, conversationId, request.getLastReadSeq());
        return ApiResponse.ok(new ReadResponse(seq));
    }

    @Data
    public static class ReadRequest {
        @NotNull
        @Min(0)
        private Long lastReadSeq;
    }

    public record ReadResponse(long lastReadSeq) {
    }
}
