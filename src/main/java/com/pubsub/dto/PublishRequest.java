package com.pubsub.dto;

import com.pubsub.model.DeliveryGuarantee;
import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * Request DTO for publishing a message to a topic.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PublishRequest {

    @NotBlank(message = "Topic is required")
    private String topic;

    @NotBlank(message = "Payload is required")
    private String payload;

    private Map<String, String> headers;

    @Builder.Default
    private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    @Builder.Default
    private int priority = 0;

    /** Time-to-live in milliseconds. 0 means no expiration. */
    @Builder.Default
    private long ttlMs = 0;

    /** Source identifier of the publisher. */
    private String source;
}
