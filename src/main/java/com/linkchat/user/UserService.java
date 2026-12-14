package com.linkchat.user;

import com.linkchat.common.api.ApiException;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
@RequiredArgsConstructor
public class UserService {

    private final UserMapper userMapper;
    private final BCryptPasswordEncoder passwordEncoder;

    public Optional<User> findById(long id) {
        return Optional.ofNullable(userMapper.selectById(id));
    }

    public User requireById(long id) {
        return findById(id).orElseThrow(() -> ApiException.notFound("user not found"));
    }

    public Optional<User> findByUsername(String username) {
        return Optional.ofNullable(userMapper.selectByUsername(username));
    }

    public User create(String username, String rawPassword, String nickname) {
        User user = new User();
        user.setUsername(username);
        user.setPassword(passwordEncoder.encode(rawPassword));
        user.setNickname(nickname);
        userMapper.insert(user);
        return user;
    }

    public User ensureUser(String username, String rawPassword, String nickname) {
        Optional<User> existing = findByUsername(username);
        if (existing.isPresent()) {
            return existing.get();
        }
        try {
            return create(username, rawPassword, nickname);
        } catch (DuplicateKeyException e) {
            return findByUsername(username).orElseThrow();
        }
    }
}
