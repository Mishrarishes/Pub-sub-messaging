package com.pubsub.dto;

import com.pubsub.model.DeliveryGuarantee;
import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request DTO for creating a new topic.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TopicCreateRequest {

    @NotBlank(message = "Topic name is required")
    private String name;

    private String description;

    @Builder.Default
    private boolean durable = true;

    @Builder.Default
    private boolean autoDelete = false;

    @Builder.Default
    private DeliveryGuarantee defaultDeliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    @Builder.Default
    private long maxMessageSize = 0;
}
