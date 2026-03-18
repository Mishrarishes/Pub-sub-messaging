package com.pubsub.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;

/**
 * Represents a topic in the pub-sub system.
 * Topics support wildcard patterns for flexible routing:
 *   - '*' matches exactly one word   (e.g., "orders.*" matches "orders.created")
 *   - '#' matches zero or more words  (e.g., "orders.#" matches "orders.created.us")
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Topic implements Serializable {

    /** Unique topic name (e.g., "orders.created", "payments.#"). */
    private String name;

    /** Human-readable description. */
    private String description;

    /** Whether this topic is durable (survives broker restarts). */
    @Builder.Default
    private boolean durable = true;

    /** Whether to auto-delete when no subscriptions remain. */
    @Builder.Default
    private boolean autoDelete = false;

    /** Default delivery guarantee for subscribers of this topic. */
    @Builder.Default
    private DeliveryGuarantee defaultDeliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    /** Maximum message size in bytes (0 = unlimited). */
    @Builder.Default
    private long maxMessageSize = 0;

    /** Timestamp when the topic was created. */
    @Builder.Default
    private Instant createdAt = Instant.now();

    /** Number of active subscriptions. */
    @Builder.Default
    private int subscriptionCount = 0;
}
