package com.linkchat.kafka;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaConfig {

    private final KafkaProperties kafkaProperties;

    @Bean
    public ConsumerFactory<String, String> linkchatConsumerFactory() {
        Map<String, Object> props = kafkaProperties.buildConsumerProperties();
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + Topics.DLT_SUFFIX, record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new ExponentialBackOffWithMaxRetries(3));
        handler.setCommitRecovered(true);
        return handler;
    }

    /**
     * Batch listener with manual ack: the consumer reads up to max.poll.records
     * events, groups them by conversation (the "session-level aggregator"), and
     * acknowledges only after the batch (and its fallback rows) is durable.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> linkchatConsumerFactory,
            DefaultErrorHandler kafkaErrorHandler,
            @Value("${linkchat.kafka.consumer-concurrency:3}") int concurrency) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(linkchatConsumerFactory);
        factory.setBatchListener(true);
        factory.setConcurrency(concurrency);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    @Bean
    public NewTopic messageTopic() {
        return TopicBuilder.name(Topics.MESSAGE).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic readTopic() {
        return TopicBuilder.name(Topics.READ).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic statusTopic() {
        return TopicBuilder.name(Topics.STATUS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic messageDltTopic() {
        return TopicBuilder.name(Topics.MESSAGE + Topics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic readDltTopic() {
        return TopicBuilder.name(Topics.READ + Topics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic statusDltTopic() {
        return TopicBuilder.name(Topics.STATUS + Topics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }
}
