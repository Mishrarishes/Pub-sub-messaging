package com.pubsub.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Response DTO returned after publishing a message.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PublishResponse {

    private String messageId;
    private String topic;
    private String status;
    private Instant timestamp;
    private boolean deduplicated;
}
