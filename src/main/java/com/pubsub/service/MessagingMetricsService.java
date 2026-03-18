package com.pubsub.service;

import io.micrometer.core.instrument.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom metrics service for monitoring pub-sub message throughput,
 * latency, consumer lag, deduplication rates, and DLQ activity.
 *
 * Integrates with Micrometer/Prometheus for real-time dashboards.
 */
@Slf4j
@Service
public class MessagingMetricsService {

    private final MeterRegistry meterRegistry;

    // Counters
    private final Counter publishedCounter;
    private final Counter consumedCounter;
    private final Counter failedCounter;
    private final Counter duplicateCounter;
    private final Counter deadLetteredCounter;
    private final Counter retriedCounter;

    // Gauges
    private final AtomicLong activeConsumers = new AtomicLong(0);
    private final AtomicLong activeSubscriptions = new AtomicLong(0);
    private final AtomicLong consumerGroupCount = new AtomicLong(0);

    // Timers
    private final Timer publishLatencyTimer;
    private final Timer consumeLatencyTimer;

    public MessagingMetricsService(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Message counters
        this.publishedCounter = Counter.builder("pubsub.messages.published")
                .description("Total messages published")
                .register(meterRegistry);

        this.consumedCounter = Counter.builder("pubsub.messages.consumed")
                .description("Total messages consumed")
                .register(meterRegistry);

        this.failedCounter = Counter.builder("pubsub.messages.failed")
                .description("Total messages that failed processing")
                .register(meterRegistry);

        this.duplicateCounter = Counter.builder("pubsub.messages.duplicated")
                .description("Total duplicate messages detected")
                .register(meterRegistry);

        this.deadLetteredCounter = Counter.builder("pubsub.messages.dead_lettered")
                .description("Total messages sent to DLQ")
                .register(meterRegistry);

        this.retriedCounter = Counter.builder("pubsub.messages.retried")
                .description("Total messages retried from DLQ")
                .register(meterRegistry);

        // Gauges for active resources
        Gauge.builder("pubsub.consumers.active", activeConsumers, AtomicLong::doubleValue)
                .description("Number of active consumers")
                .register(meterRegistry);

        Gauge.builder("pubsub.subscriptions.active", activeSubscriptions, AtomicLong::doubleValue)
                .description("Number of active subscriptions")
                .register(meterRegistry);

        Gauge.builder("pubsub.consumer_groups.count", consumerGroupCount, AtomicLong::doubleValue)
                .description("Number of consumer groups")
                .register(meterRegistry);

        // Latency timers
        this.publishLatencyTimer = Timer.builder("pubsub.publish.latency")
                .description("Message publish latency")
                .register(meterRegistry);

        this.consumeLatencyTimer = Timer.builder("pubsub.consume.latency")
                .description("Message consume latency")
                .register(meterRegistry);
    }

    // ───────────── Recording Methods ─────────────

    public void recordPublishedMessage(String topic) {
        publishedCounter.increment();
        Counter.builder("pubsub.messages.published.topic")
                .tag("topic", topic)
                .register(meterRegistry)
                .increment();
    }

    public void recordConsumedMessage(String topic, String consumerGroup) {
        consumedCounter.increment();
        Counter.builder("pubsub.messages.consumed.topic")
                .tag("topic", topic)
                .tag("consumer_group", consumerGroup != null ? consumerGroup : "individual")
                .register(meterRegistry)
                .increment();
    }

    public void recordFailedMessage(String topic) {
        failedCounter.increment();
    }

    public void recordDuplicateMessage() {
        duplicateCounter.increment();
    }

    public void recordDeadLetteredMessage() {
        deadLetteredCounter.increment();
    }

    public void recordRetriedMessage() {
        retriedCounter.increment();
    }

    public void recordPublishLatency(long nanos) {
        publishLatencyTimer.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordConsumeLatency(long nanos) {
        consumeLatencyTimer.record(nanos, TimeUnit.NANOSECONDS);
    }

    // ───────────── Gauge Updates ─────────────

    public void incrementActiveConsumers() {
        activeConsumers.incrementAndGet();
    }

    public void decrementActiveConsumers() {
        activeConsumers.decrementAndGet();
    }

    public void setActiveSubscriptions(long count) {
        activeSubscriptions.set(count);
    }

    public void setConsumerGroupCount(long count) {
        consumerGroupCount.set(count);
    }

    // ───────────── Getters for API ─────────────

    public double getTotalPublished() {
        return publishedCounter.count();
    }

    public double getTotalConsumed() {
        return consumedCounter.count();
    }

    public double getTotalFailed() {
        return failedCounter.count();
    }

    public double getTotalDuplicated() {
        return duplicateCounter.count();
    }

    public double getTotalDeadLettered() {
        return deadLetteredCounter.count();
    }

    public long getActiveConsumerCount() {
        return activeConsumers.get();
    }
}
