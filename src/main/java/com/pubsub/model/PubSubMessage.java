package com.pubsub.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Core message entity for the pub-sub system.
 * Each message carries a unique ID for deduplication, a topic for routing,
 * a payload, headers for metadata, and timestamps for tracking.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class PubSubMessage implements Serializable {

    /** Unique message identifier used for deduplication. */
    @Builder.Default
    private String messageId = UUID.randomUUID().toString();

    /** Topic this message is published to. Supports wildcard routing patterns. */
    private String topic;

    /** The message body/content. */
    private String payload;

    /** Optional headers for metadata (e.g., content-type, correlation-id). */
    private Map<String, String> headers;

    /** Delivery guarantee mode for this message. */
    @Builder.Default
    private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    /** Priority level (0 = lowest, 10 = highest). */
    @Builder.Default
    private int priority = 0;

    /** Timestamp when the message was published. */
    @Builder.Default
    private Instant timestamp = Instant.now();

    /** Time-to-live in milliseconds. 0 means no expiration. */
    @Builder.Default
    private long ttlMs = 0;

    /** Number of delivery attempts so far. */
    @Builder.Default
    private int retryCount = 0;

    /** Maximum number of retries before dead-lettering. */
    @Builder.Default
    private int maxRetries = 3;

    /** Current status of the message. */
    @Builder.Default
    private MessageStatus status = MessageStatus.PENDING;

    /** The producer/source that sent this message. */
    private String source;

    /**
     * Check if this message has expired based on its TTL.
     */
    public boolean isExpired() {
        if (ttlMs <= 0) return false;
        return Instant.now().isAfter(timestamp.plusMillis(ttlMs));
    }

    /**
     * Check if this message can be retried.
     */
    public boolean canRetry() {
        return retryCount < maxRetries;
    }

    /**
     * Increment the retry counter and return the updated message.
     */
    public PubSubMessage incrementRetry() {
        this.retryCount++;
        return this;
    }
}
