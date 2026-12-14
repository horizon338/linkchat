package com.linkchat.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Archives records that exhausted consumer retries. Failures here are logged
 * and the offset is still acknowledged to avoid a poison-pill loop; the raw
 * record remains available in the DLT topic.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DltConsumer {

    private final DeadLetterService deadLetterService;

    @KafkaListener(
            topics = {Topics.MESSAGE + Topics.DLT_SUFFIX,
                    Topics.READ + Topics.DLT_SUFFIX,
                    Topics.STATUS + Topics.DLT_SUFFIX},
            groupId = "linkchat-dlt")
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        for (ConsumerRecord<String, String> record : records) {
            String source = record.topic().endsWith(Topics.DLT_SUFFIX)
                    ? record.topic().substring(0, record.topic().length() - Topics.DLT_SUFFIX.length())
                    : record.topic();
            try {
                deadLetterService.record(source, record.key(), record.value(),
                        "consumer retries exhausted (partition=" + record.partition() + ", offset=" + record.offset() + ")");
            } catch (Exception e) {
                log.error("failed to archive DLT record topic={} offset={}", record.topic(), record.offset(), e);
            }
        }
        ack.acknowledge();
    }
}
