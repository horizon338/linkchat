package com.linkchat.message;

import com.linkchat.common.util.JsonUtils;
import com.linkchat.kafka.DeadLetterService;
import com.linkchat.kafka.Topics;
import com.linkchat.message.event.ImStatusEvent;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Bulk-persists the Redis status hash. Updates are monotonic via FIELD(), so a
 * delayed event can never move a message backward.
 */
@Component
@RequiredArgsConstructor
public class StatusConsumer {

    private static final Set<String> ALLOWED = Set.of("SENT", "DELIVERED", "READ");

    private static final String UPDATE_STATUS = """
            UPDATE im_message SET status = :status
            WHERE id = :id
              AND FIELD(status, 'SENDING', 'SENT', 'DELIVERED', 'READ')
                  < FIELD(:status, 'SENDING', 'SENT', 'DELIVERED', 'READ')
            """;

    private final JsonUtils json;
    private final NamedParameterJdbcTemplate jdbc;
    private final DeadLetterService deadLetterService;

    @KafkaListener(topics = Topics.STATUS, groupId = "linkchat-status")
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        List<SqlParameterSource> updates = new ArrayList<>();
        for (ConsumerRecord<String, String> record : records) {
            ImStatusEvent event;
            try {
                event = json.fromJson(record.value(), ImStatusEvent.class);
            } catch (Exception e) {
                deadLetterService.record(Topics.STATUS, record.key(), record.value(),
                        "malformed payload: " + e.getMessage());
                continue;
            }
            for (ImStatusEvent.StatusUpdate update : event.statuses()) {
                if (update.status() == null || !ALLOWED.contains(update.status())) {
                    continue;
                }
                long id;
                try {
                    id = Long.parseLong(update.messageId());
                } catch (NumberFormatException e) {
                    continue;
                }
                updates.add(new MapSqlParameterSource()
                        .addValue("id", id)
                        .addValue("status", update.status()));
            }
        }
        if (!updates.isEmpty()) {
            jdbc.batchUpdate(UPDATE_STATUS, updates.toArray(SqlParameterSource[]::new));
        }
        ack.acknowledge();
    }
}
