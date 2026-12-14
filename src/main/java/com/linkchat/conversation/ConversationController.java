package com.linkchat.conversation;

import com.linkchat.common.api.ApiResponse;
import com.linkchat.common.web.AuthInterceptor;
import com.linkchat.conversation.dto.ConversationVO;
import com.linkchat.conversation.dto.CreateGroupRequest;
import com.linkchat.conversation.dto.CreateSingleRequest;
import com.linkchat.conversation.dto.MemberVO;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/conversations")
@RequiredArgsConstructor
public class ConversationController {

    private final ConversationService conversationService;

    @PostMapping("/single")
    public ApiResponse<ConversationVO> createSingle(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @Valid @RequestBody CreateSingleRequest request) {
        return ApiResponse.ok(conversationService.createSingle(userId, request.getPeerId()));
    }

    @PostMapping("/group")
    public ApiResponse<ConversationVO> createGroup(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @Valid @RequestBody CreateGroupRequest request) {
        return ApiResponse.ok(conversationService.createGroup(userId, request.getName(), request.getMemberIds()));
    }

    @GetMapping
    public ApiResponse<List<ConversationVO>> list(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId) {
        return ApiResponse.ok(conversationService.list(userId));
    }

    @GetMapping("/{conversationId}/members")
    public ApiResponse<List<MemberVO>> members(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable Long conversationId) {
        return ApiResponse.ok(conversationService.members(conversationId, userId));
    }
}
