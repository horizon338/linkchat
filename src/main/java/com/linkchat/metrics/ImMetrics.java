package com.linkchat.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class ImMetrics {

    private final Counter published;
    private final Counter persisted;
    private final Counter dedupHits;
    private final Counter batchFallbacks;
    private final Counter wsAckRetries;
    private final Counter wsAckDropped;
    private final Counter deadLetters;
    private final Counter readFallbacks;
    private final Counter statusFlushed;
    private final Counter wsPushedMessages;
    private final MeterRegistry registry;

    private final Timer publishLatency;
    private final Timer persistLatency;

    public ImMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.published = Counter.builder("im_messages_published_total").register(registry);
        this.persisted = Counter.builder("im_messages_persisted_total").register(registry);
        this.dedupHits = Counter.builder("im_dedup_hits_total").register(registry);
        this.batchFallbacks = Counter.builder("im_batch_fallback_total").register(registry);
        this.wsAckRetries = Counter.builder("im_ws_ack_retries_total").register(registry);
        this.wsAckDropped = Counter.builder("im_ws_ack_dropped_total").register(registry);
        this.deadLetters = Counter.builder("im_dead_letters_total").register(registry);
        this.readFallbacks = Counter.builder("im_read_fallback_total").register(registry);
        this.statusFlushed = Counter.builder("im_status_flushed_total").register(registry);
        this.wsPushedMessages = Counter.builder("im_ws_pushed_messages_total").register(registry);
        this.publishLatency = Timer.builder("im_publish_latency")
                .publishPercentileHistogram()
                .register(registry);
        this.persistLatency = Timer.builder("im_consumer_persist_latency")
                .publishPercentileHistogram()
                .register(registry);
    }

    public void recordPublish(long nanos) {
        published.increment();
        publishLatency.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordPersist(long nanos, int batchSize) {
        persisted.increment(batchSize);
        persistLatency.record(nanos, TimeUnit.NANOSECONDS);
        registry.summary("im_consumer_batch_size").record(batchSize);
    }

    public void dedupHit() {
        dedupHits.increment();
    }

    public void batchFallback() {
        batchFallbacks.increment();
    }

    public void push(String mode) {
        registry.counter("im_push_total", "mode", mode).increment();
    }

    public void wsAckRetry() {
        wsAckRetries.increment();
    }

    public void wsAckDropped() {
        wsAckDropped.increment();
    }

    public void deadLetter() {
        deadLetters.increment();
    }

    public void readFallback() {
        readFallbacks.increment();
    }

    public void statusFlushed(int count) {
        statusFlushed.increment(count);
    }

    public void wsPushed(int count) {
        wsPushedMessages.increment(count);
    }
}
