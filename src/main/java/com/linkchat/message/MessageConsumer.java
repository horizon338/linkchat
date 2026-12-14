package com.linkchat.message;

import com.linkchat.kafka.DeadLetterService;
import com.linkchat.kafka.Topics;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.message.event.ImMessageEvent;
import com.linkchat.metrics.ImMetrics;
import com.linkchat.common.util.JsonUtils;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Session(conversation)-level aggregator. One Kafka poll is grouped by
 * conversation and persisted as a batch transaction; batch failure degrades to
 * one-row transactions so a single poison message does not drop the batch.
 * Cache, status and push happen only for rows that were actually inserted.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class MessageConsumer {

    private final JsonUtils json;
    private final MessagePersistService persistService;
    private final MessageCacheService messageCacheService;
    private final MessageStatusService messageStatusService;
    private final MessageDispatchService dispatchService;
    private final MessageAssembler assembler;
    private final DeadLetterService deadLetterService;
    private final ImMetrics metrics;

    @KafkaListener(topics = Topics.MESSAGE, groupId = "linkchat-message")
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        long start = System.nanoTime();
        Map<Long, List<ImMessageEvent>> grouped = new LinkedHashMap<>();
        for (ConsumerRecord<String, String> record : records) {
            try {
                ImMessageEvent event = json.fromJson(record.value(), ImMessageEvent.class);
                grouped.computeIfAbsent(event.conversationId(), key -> new ArrayList<>()).add(event);
            } catch (Exception e) {
                deadLetterService.record(Topics.MESSAGE, record.key(), record.value(),
                        "malformed payload: " + e.getMessage());
            }
        }

        for (Map.Entry<Long, List<ImMessageEvent>> entry : grouped.entrySet()) {
            long conversationId = entry.getKey();
            List<ImMessageEvent> events = entry.getValue();
            List<ImMessageEvent> inserted;
            try {
                inserted = persistService.persistBatch(events);
            } catch (Exception batchError) {
                metrics.batchFallback();
                log.warn("batch persist failed conv={} size={}, degrading to row-by-row",
                        conversationId, events.size(), batchError);
                inserted = new ArrayList<>();
                for (ImMessageEvent event : events) {
                    try {
                        if (persistService.persistOne(event)) {
                            inserted.add(event);
                        }
                    } catch (Exception rowError) {
                        try {
                            deadLetterService.record(Topics.MESSAGE, String.valueOf(conversationId),
                                    json.toJson(event), "persist failed: " + rowError.getMessage());
                        } catch (Exception deadLetterError) {
                            // Cannot even archive the row: fail the poll so Kafka redelivers the batch.
                            throw new IllegalStateException("dead letter store unavailable", deadLetterError);
                        }
                    }
                }
            }
            if (!inserted.isEmpty()) {
                afterPersist(conversationId, inserted);
            }
        }

        metrics.recordPersist(System.nanoTime() - start, records.size());
        ack.acknowledge();
    }

    private void afterPersist(long conversationId, List<ImMessageEvent> inserted) {
        List<MessageVO> messages = new ArrayList<>(inserted.size());
        for (ImMessageEvent event : inserted) {
            try {
                MessageVO vo = assembler.fromEvent(event);
                messageCacheService.cacheMessage(vo);
                messageStatusService.markSent(conversationId, event.messageId());
                messages.add(vo);
            } catch (Exception e) {
                log.warn("post-persist cache update failed message={}", event.messageId(), e);
            }
        }
        if (!messages.isEmpty()) {
            dispatchService.dispatch(conversationId, messages);
        }
    }
}
