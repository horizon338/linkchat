package com.linkchat.file;

import com.linkchat.common.api.ApiResponse;
import com.linkchat.common.web.AuthInterceptor;
import com.linkchat.file.dto.CompleteUploadResponse;
import com.linkchat.file.dto.InitUploadRequest;
import com.linkchat.file.dto.InitUploadResponse;
import com.linkchat.file.dto.PartsResponse;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/files")
@RequiredArgsConstructor
public class FileController {

    private final FileService fileService;

    @PostMapping("/init")
    public ApiResponse<InitUploadResponse> init(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @Valid @RequestBody InitUploadRequest request) {
        return ApiResponse.ok(fileService.init(userId, request));
    }

    @GetMapping("/upload/{uploadId}/parts")
    public ApiResponse<PartsResponse> parts(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable String uploadId) {
        return ApiResponse.ok(fileService.listParts(userId, uploadId));
    }

    @PostMapping("/upload/{uploadId}/complete")
    public ApiResponse<CompleteUploadResponse> complete(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable String uploadId) {
        return ApiResponse.ok(fileService.complete(userId, uploadId));
    }

    @PostMapping("/upload/{uploadId}/abort")
    public ApiResponse<Void> abort(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable String uploadId) {
        fileService.abort(userId, uploadId);
        return ApiResponse.ok();
    }

    @GetMapping("/{fileId}/url")
    public ApiResponse<UrlResponse> url(
            @RequestAttribute(AuthInterceptor.USER_ID_ATTRIBUTE) Long userId,
            @PathVariable Long fileId) {
        return ApiResponse.ok(new UrlResponse(fileService.downloadUrl(userId, fileId)));
    }

    public record UrlResponse(String url) {
    }
}
