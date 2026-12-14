package com.linkchat.kafka;

import com.linkchat.metrics.ImMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class DeadLetterService {

    private final JdbcTemplate jdbc;
    private final ImMetrics metrics;

    public void record(String source, String refKey, String payload, String reason) {
        jdbc.update("""
                INSERT INTO im_dead_letter(source, ref_key, payload, reason)
                VALUES (?, ?, ?, ?)
                """, source, truncate(refKey, 120), truncate(payload, 60_000), truncate(reason, 500));
        metrics.deadLetter();
        log.warn("dead letter recorded source={} ref={} reason={}", source, refKey, reason);
    }

    private static String truncate(String value, int max) {
        if (value == null) {
            return null;
        }
        return value.length() <= max ? value : value.substring(0, max);
    }
}
