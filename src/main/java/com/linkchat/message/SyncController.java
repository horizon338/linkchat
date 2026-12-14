package com.linkchat.message;

import com.linkchat.common.api.ApiResponse;
import com.linkchat.common.web.AuthInterceptor;
import com.linkchat.message.dto.SyncConversationVO;
import com.linkchat.message.dto.SyncRequest;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequiredArgsConstructor
public class SyncController {

    private final MessageQueryService messageQueryService;

    /** reconnect / offline sync: cursor per conversation in, message delta out */
    @PostMapping("/api/sync")
    public ApiResponse<List<SyncConversationVO>> sync(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @Valid @RequestBody SyncRequest request) {
        return ApiResponse.ok(messageQueryService.sync(userId, request.getCursors()));
    }
}
