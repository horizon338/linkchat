package com.linkchat.common.web;

import com.linkchat.auth.JwtService;
import com.linkchat.common.api.ApiException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
@RequiredArgsConstructor
public class AuthInterceptor implements HandlerInterceptor {

    public static final String USER_ID_ATTRIBUTE = "userId";

    private final JwtService jwtService;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String header = request.getHeader("Authorization");
        if (header == null || !header.startsWith("Bearer ")) {
            throw ApiException.unauthorized("missing bearer token");
        }
        Long userId = jwtService.parseUserId(header.substring(7).trim());
        if (userId == null) {
            throw ApiException.unauthorized("invalid token");
        }
        request.setAttribute(USER_ID_ATTRIBUTE, userId);
        return true;
    }
}
