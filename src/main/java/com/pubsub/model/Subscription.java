package com.pubsub.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;

/**
 * Represents a subscription binding a consumer (or consumer group) to a topic.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Subscription implements Serializable {

    /** Unique subscription identifier. */
    private String subscriptionId;

    /** Topic pattern this subscription is bound to (supports wildcards). */
    private String topicPattern;

    /** Consumer group this subscription belongs to (null for individual). */
    private String consumerGroup;

    /** Delivery guarantee override for this subscription. */
    @Builder.Default
    private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    /** Whether the subscription queue is durable. */
    @Builder.Default
    private boolean durable = true;

    /** Maximum number of unacknowledged messages (prefetch count). */
    @Builder.Default
    private int prefetchCount = 10;

    /** Whether this subscription is currently active. */
    @Builder.Default
    private boolean active = true;

    /** Timestamp when the subscription was created. */
    @Builder.Default
    private Instant createdAt = Instant.now();

    /** Callback URL for webhook-based delivery (optional). */
    private String callbackUrl;
}
