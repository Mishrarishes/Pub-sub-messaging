package com.pubsub.dto;

import com.pubsub.model.DeliveryGuarantee;
import com.pubsub.model.LoadBalancingStrategy;
import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request DTO for creating a subscription or joining a consumer group.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SubscribeRequest {

    @NotBlank(message = "Topic pattern is required")
    private String topicPattern;

    /** Consumer group ID. If null, creates an individual subscription. */
    private String consumerGroup;

    @Builder.Default
    private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    @Builder.Default
    private LoadBalancingStrategy loadBalancingStrategy = LoadBalancingStrategy.ROUND_ROBIN;

    /** Number of messages to prefetch. */
    @Builder.Default
    private int prefetchCount = 10;

    /** Webhook callback URL for push-based delivery (optional). */
    private String callbackUrl;
}
