package com.pubsub.controller;

import com.pubsub.dto.PublishRequest;
import com.pubsub.dto.PublishResponse;
import com.pubsub.service.MessagePublisherService;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * REST controller for publishing messages to topics.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/messages")
public class MessageController {

    private final MessagePublisherService publisherService;

    public MessageController(MessagePublisherService publisherService) {
        this.publisherService = publisherService;
    }

    /**
     * Publish a single message to a topic.
     *
     * POST /api/v1/messages/publish
     */
    @PostMapping("/publish")
    public ResponseEntity<PublishResponse> publish(@Valid @RequestBody PublishRequest request) {
        log.info("Publishing message to topic: {}", request.getTopic());
        PublishResponse response = publisherService.publish(request);
        return ResponseEntity.ok(response);
    }

    /**
     * Publish multiple messages in a batch.
     *
     * POST /api/v1/messages/publish/batch
     */
    @PostMapping("/publish/batch")
    public ResponseEntity<List<PublishResponse>> publishBatch(
            @Valid @RequestBody List<PublishRequest> requests) {
        log.info("Publishing batch of {} messages", requests.size());
        List<PublishResponse> responses = requests.stream()
                .map(publisherService::publish)
                .toList();
        return ResponseEntity.ok(responses);
    }
}
