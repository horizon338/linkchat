package com.linkchat.read;

import com.linkchat.common.util.JsonUtils;
import com.linkchat.kafka.DeadLetterService;
import com.linkchat.kafka.Topics;
import com.linkchat.message.MessageCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Validates read watermarks against the conversation's published latest seq
 * before advancing the durable receipt; invalid events go to the dead letter
 * table instead of corrupting the watermark.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReadConsumer {

    private final JsonUtils json;
    private final ReadStateStore readStateStore;
    private final MessageCacheService messageCacheService;
    private final DeadLetterService deadLetterService;

    @KafkaListener(topics = Topics.READ, groupId = "linkchat-read")
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        for (ConsumerRecord<String, String> record : records) {
            ImReadEvent event;
            try {
                event = json.fromJson(record.value(), ImReadEvent.class);
            } catch (Exception e) {
                deadLetterService.record(Topics.READ, record.key(), record.value(),
                        "malformed payload: " + e.getMessage());
                continue;
            }
            long latest = messageCacheService.getLastSeq(event.conversationId());
            if (event.lastReadSeq() < 0 || event.lastReadSeq() > latest) {
                deadLetterService.record(Topics.READ, record.key(), record.value(),
                        "read seq " + event.lastReadSeq() + " outside conversation range [0," + latest + "]");
                continue;
            }
            readStateStore.upsert(event.conversationId(), event.userId(), event.lastReadSeq());
        }
        ack.acknowledge();
    }
}
