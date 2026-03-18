package com.pubsub.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Response DTO returned after creating a subscription.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SubscribeResponse {

    private String subscriptionId;
    private String topicPattern;
    private String consumerGroup;
    private String queueName;
    private String status;
    private Instant createdAt;
}
