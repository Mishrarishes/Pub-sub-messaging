package com.pubsub.controller;

import com.pubsub.dto.SubscribeRequest;
import com.pubsub.dto.SubscribeResponse;
import com.pubsub.model.PubSubMessage;
import com.pubsub.service.HeartbeatService;
import com.pubsub.service.MessageConsumerService;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST controller for subscribing to topics and managing consumer groups.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/subscriptions")
public class SubscriptionController {

    private final MessageConsumerService consumerService;
    private final HeartbeatService heartbeatService;

    public SubscriptionController(MessageConsumerService consumerService,
                                   HeartbeatService heartbeatService) {
        this.consumerService = consumerService;
        this.heartbeatService = heartbeatService;
    }

    /**
     * Create a new subscription to a topic pattern.
     *
     * POST /api/v1/subscriptions
     */
    @PostMapping
    public ResponseEntity<SubscribeResponse> subscribe(@Valid @RequestBody SubscribeRequest request) {
        log.info("Creating subscription for pattern: {}", request.getTopicPattern());
        SubscribeResponse response = consumerService.subscribe(request);

        // Register for heartbeat monitoring
        heartbeatService.registerConsumer(response.getSubscriptionId());
        heartbeatService.onConsumerDeath(response.getSubscriptionId(),
                () -> consumerService.unsubscribe(response.getSubscriptionId()));

        return ResponseEntity.ok(response);
    }

    /**
     * Remove a subscription.
     *
     * DELETE /api/v1/subscriptions/{subscriptionId}
     */
    @DeleteMapping("/{subscriptionId}")
    public ResponseEntity<Map<String, String>> unsubscribe(@PathVariable String subscriptionId) {
        log.info("Removing subscription: {}", subscriptionId);
        heartbeatService.deregisterConsumer(subscriptionId);
        boolean removed = consumerService.unsubscribe(subscriptionId);

        if (removed) {
            return ResponseEntity.ok(Map.of(
                    "subscriptionId", subscriptionId,
                    "status", "REMOVED"));
        } else {
            return ResponseEntity.notFound().build();
        }
    }

    /**
     * Get messages received by a subscription.
     *
     * GET /api/v1/subscriptions/{subscriptionId}/messages
     */
    @GetMapping("/{subscriptionId}/messages")
    public ResponseEntity<List<PubSubMessage>> getMessages(@PathVariable String subscriptionId) {
        List<PubSubMessage> messages = consumerService.getReceivedMessages(subscriptionId);
        return ResponseEntity.ok(messages);
    }

    /**
     * Send a heartbeat for a subscription (consumer keep-alive).
     *
     * POST /api/v1/subscriptions/{subscriptionId}/heartbeat
     */
    @PostMapping("/{subscriptionId}/heartbeat")
    public ResponseEntity<Map<String, String>> heartbeat(@PathVariable String subscriptionId) {
        heartbeatService.sendHeartbeat(subscriptionId);
        return ResponseEntity.ok(Map.of(
                "subscriptionId", subscriptionId,
                "status", "HEARTBEAT_SENT"));
    }
}
