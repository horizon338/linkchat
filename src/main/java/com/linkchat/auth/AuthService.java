package com.linkchat.auth;

import com.linkchat.auth.dto.LoginRequest;
import com.linkchat.auth.dto.LoginResponse;
import com.linkchat.auth.dto.RegisterRequest;
import com.linkchat.common.api.ApiException;
import com.linkchat.user.User;
import com.linkchat.user.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class AuthService {

    private final UserService userService;
    private final JwtService jwtService;
    private final BCryptPasswordEncoder passwordEncoder;

    @Transactional
    public LoginResponse register(RegisterRequest request) {
        String nickname = request.getNickname() == null || request.getNickname().isBlank()
                ? request.getUsername() : request.getNickname();
        User user;
        try {
            user = userService.create(request.getUsername(), request.getPassword(), nickname);
        } catch (DuplicateKeyException e) {
            throw ApiException.conflict("username already exists");
        }
        String token = jwtService.createToken(user.getId(), user.getUsername());
        return new LoginResponse(user.getId(), user.getUsername(), user.getNickname(), token);
    }

    public LoginResponse login(LoginRequest request) {
        User user = userService.findByUsername(request.getUsername())
                .orElseThrow(() -> ApiException.unauthorized("invalid username or password"));
        if (!passwordEncoder.matches(request.getPassword(), user.getPassword())) {
            throw ApiException.unauthorized("invalid username or password");
        }
        String token = jwtService.createToken(user.getId(), user.getUsername());
        return new LoginResponse(user.getId(), user.getUsername(), user.getNickname(), token);
    }
}
