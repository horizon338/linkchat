package com.linkchat.file;

import com.linkchat.config.LinkChatProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

/**
 * Reference check: an ACTIVE object never linked to a message after the TTL is
 * an orphan and is removed. Unfinished uploads are expired by the MinIO
 * lifecycle rule; the DB rows are marked CLEANED here.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class FileCleanupJob {

    private final JdbcTemplate jdbc;
    private final MinioStorage storage;
    private final LinkChatProperties properties;

    @Scheduled(fixedDelay = 600_000, initialDelay = 180_000)
    public void cleanup() {
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC)
                .minusHours(properties.getFile().getOrphanTtlHours());
        List<Map<String, Object>> orphans = jdbc.queryForList("""
                SELECT id, object_key FROM im_file
                WHERE status = 'ACTIVE' AND message_id IS NULL AND created_at < ?
                LIMIT 100
                """, Timestamp.valueOf(cutoff));
        for (Map<String, Object> orphan : orphans) {
            long id = ((Number) orphan.get("id")).longValue();
            String objectKey = (String) orphan.get("object_key");
            try {
                if (objectKey != null) {
                    storage.removeObject(objectKey);
                }
                jdbc.update("UPDATE im_file SET status = 'CLEANED' WHERE id = ?", id);
                log.info("cleaned orphan file id={} key={}", id, objectKey);
            } catch (Exception e) {
                log.warn("orphan cleanup failed id={}", id, e);
            }
        }

        Timestamp staleUpload = Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC).minusHours(24));
        int marked = jdbc.update("""
                UPDATE im_file SET status = 'CLEANED'
                WHERE status = 'UPLOADING' AND created_at < ?
                """, staleUpload);
        if (marked > 0) {
            log.info("marked {} stale uploads as CLEANED", marked);
        }
    }
}
