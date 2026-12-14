package com.linkchat.message;

import com.linkchat.message.event.ImMessageEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Durable write path. A batch of events from one conversation is written in a
 * single transaction (inbox + message + conversation watermark); if the batch
 * fails, the caller degrades to one-row transactions so a single bad record
 * does not take the whole batch down.
 */
@Service
@RequiredArgsConstructor
public class MessagePersistService {

    private static final String INSERT_INBOX = """
            INSERT IGNORE INTO im_message_inbox(request_hash, conversation_id, message_id, sender_id, created_at)
            VALUES (:hash, :cid, :mid, :sid, :createdAt)
            """;

    private static final String INSERT_MESSAGE = """
            INSERT INTO im_message(id, conversation_id, seq, sender_id, client_msg_id, type, content,
                                   file_id, extra, status, created_at)
            VALUES (:id, :cid, :seq, :sid, :clientMsgId, :type, :content, :fileId, :extra, 'SENT', :createdAt)
            """;

    private static final String UPDATE_CONVERSATION = """
            UPDATE im_conversation
            SET last_seq = GREATEST(last_seq, :seq), updated_at = CURRENT_TIMESTAMP(3)
            WHERE id = :cid
            """;

    private static final String LINK_FILE = """
            UPDATE im_file SET message_id = :mid
            WHERE id = :fid AND message_id IS NULL
            """;

    private final NamedParameterJdbcTemplate jdbc;

    /**
     * @return only events that were actually inserted (dedup hits are skipped)
     */
    @Transactional(rollbackFor = Exception.class)
    public List<ImMessageEvent> persistBatch(List<ImMessageEvent> events) {
        if (events.isEmpty()) {
            return List.of();
        }
        List<String> hashes = events.stream().map(ImMessageEvent::requestHash).distinct().toList();
        Set<String> existing = new HashSet<>(jdbc.queryForList(
                "SELECT request_hash FROM im_message_inbox WHERE request_hash IN (:hashes)",
                Map.of("hashes", hashes), String.class));

        List<ImMessageEvent> fresh = new ArrayList<>(events.size());
        for (ImMessageEvent event : events) {
            if (!existing.contains(event.requestHash())) {
                fresh.add(event);
            }
        }
        if (fresh.isEmpty()) {
            return List.of();
        }

        SqlParameterSource[] inboxRows = fresh.stream()
                .map(e -> new MapSqlParameterSource()
                        .addValue("hash", e.requestHash())
                        .addValue("cid", e.conversationId())
                        .addValue("mid", e.messageId())
                        .addValue("sid", e.senderId())
                        .addValue("createdAt", timestamp(e.createdAt())))
                .toArray(SqlParameterSource[]::new);
        jdbc.batchUpdate(INSERT_INBOX, inboxRows);

        SqlParameterSource[] messageRows = fresh.stream()
                .map(e -> new MapSqlParameterSource()
                        .addValue("id", e.messageId())
                        .addValue("cid", e.conversationId())
                        .addValue("seq", e.seq())
                        .addValue("sid", e.senderId())
                        .addValue("clientMsgId", e.clientMsgId())
                        .addValue("type", e.type())
                        .addValue("content", e.content())
                        .addValue("fileId", e.fileId())
                        .addValue("extra", e.extra())
                        .addValue("createdAt", timestamp(e.createdAt())))
                .toArray(SqlParameterSource[]::new);
        jdbc.batchUpdate(INSERT_MESSAGE, messageRows);

        linkFiles(fresh);
        updateConversations(fresh);
        return fresh;
    }

    /**
     * One-row transaction used as the batch fallback. Returns false when the
     * inbox unique key shows the message was already processed.
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean persistOne(ImMessageEvent event) {
        MapSqlParameterSource inbox = new MapSqlParameterSource()
                .addValue("hash", event.requestHash())
                .addValue("cid", event.conversationId())
                .addValue("mid", event.messageId())
                .addValue("sid", event.senderId())
                .addValue("createdAt", timestamp(event.createdAt()));
        int inserted = jdbc.update(INSERT_INBOX, inbox);
        if (inserted == 0) {
            return false;
        }
        jdbc.update(INSERT_MESSAGE, new MapSqlParameterSource()
                .addValue("id", event.messageId())
                .addValue("cid", event.conversationId())
                .addValue("seq", event.seq())
                .addValue("sid", event.senderId())
                .addValue("clientMsgId", event.clientMsgId())
                .addValue("type", event.type())
                .addValue("content", event.content())
                .addValue("fileId", event.fileId())
                .addValue("extra", event.extra())
                .addValue("createdAt", timestamp(event.createdAt())));
        linkFiles(List.of(event));
        updateConversations(List.of(event));
        return true;
    }

    private void linkFiles(List<ImMessageEvent> events) {
        List<ImMessageEvent> withFile = events.stream().filter(e -> e.fileId() != null).toList();
        if (withFile.isEmpty()) {
            return;
        }
        jdbc.batchUpdate(LINK_FILE, withFile.stream()
                .map(e -> new MapSqlParameterSource()
                        .addValue("mid", e.messageId())
                        .addValue("fid", e.fileId()))
                .toArray(SqlParameterSource[]::new));
    }

    private void updateConversations(List<ImMessageEvent> events) {
        Map<Long, Long> latest = new LinkedHashMap<>();
        for (ImMessageEvent event : events) {
            latest.merge(event.conversationId(), event.seq(), Math::max);
        }
        SqlParameterSource[] params = new ArrayList<>(latest.entrySet().stream()
                .map(entry -> new MapSqlParameterSource()
                        .addValue("cid", entry.getKey())
                        .addValue("seq", entry.getValue()))
                .toList()).toArray(SqlParameterSource[]::new);
        jdbc.batchUpdate(UPDATE_CONVERSATION, params);
    }

    private static Timestamp timestamp(long epochMillis) {
        return Timestamp.from(Instant.ofEpochMilli(epochMillis));
    }
}
