package com.pubsub.controller;

import com.pubsub.dto.TopicCreateRequest;
import com.pubsub.model.ConsumerGroup;
import com.pubsub.model.Subscription;
import com.pubsub.model.Topic;
import com.pubsub.service.TopicService;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST controller for managing topics and consumer groups.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/topics")
public class TopicController {

    private final TopicService topicService;

    public TopicController(TopicService topicService) {
        this.topicService = topicService;
    }

    /**
     * Create a new topic.
     *
     * POST /api/v1/topics
     */
    @PostMapping
    public ResponseEntity<Topic> createTopic(@Valid @RequestBody TopicCreateRequest request) {
        log.info("Creating topic: {}", request.getName());
        Topic topic = topicService.createTopic(request);
        return ResponseEntity.ok(topic);
    }

    /**
     * Get a specific topic.
     *
     * GET /api/v1/topics/{topicName}
     */
    @GetMapping("/{topicName}")
    public ResponseEntity<Topic> getTopic(@PathVariable String topicName) {
        Topic topic = topicService.getTopic(topicName);
        if (topic == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(topic);
    }

    /**
     * List all topics.
     *
     * GET /api/v1/topics
     */
    @GetMapping
    public ResponseEntity<List<Topic>> listTopics() {
        return ResponseEntity.ok(topicService.listTopics());
    }

    /**
     * Delete a topic.
     *
     * DELETE /api/v1/topics/{topicName}
     */
    @DeleteMapping("/{topicName}")
    public ResponseEntity<Map<String, String>> deleteTopic(@PathVariable String topicName) {
        log.info("Deleting topic: {}", topicName);
        boolean deleted = topicService.deleteTopic(topicName);
        if (deleted) {
            return ResponseEntity.ok(Map.of("topic", topicName, "status", "DELETED"));
        }
        return ResponseEntity.notFound().build();
    }

    /**
     * List all subscriptions (optionally filter by topic).
     *
     * GET /api/v1/topics/subscriptions/all
     */
    @GetMapping("/subscriptions/all")
    public ResponseEntity<List<Subscription>> listSubscriptions() {
        return ResponseEntity.ok(topicService.listSubscriptions());
    }

    /**
     * Find subscriptions matching a topic name.
     *
     * GET /api/v1/topics/{topicName}/subscriptions
     */
    @GetMapping("/{topicName}/subscriptions")
    public ResponseEntity<List<Subscription>> getMatchingSubscriptions(@PathVariable String topicName) {
        return ResponseEntity.ok(topicService.findMatchingSubscriptions(topicName));
    }

    /**
     * List all consumer groups.
     *
     * GET /api/v1/topics/consumer-groups/all
     */
    @GetMapping("/consumer-groups/all")
    public ResponseEntity<List<ConsumerGroup>> listConsumerGroups() {
        return ResponseEntity.ok(topicService.listConsumerGroups());
    }

    /**
     * Get a specific consumer group.
     *
     * GET /api/v1/topics/consumer-groups/{groupId}
     */
    @GetMapping("/consumer-groups/{groupId}")
    public ResponseEntity<ConsumerGroup> getConsumerGroup(@PathVariable String groupId) {
        ConsumerGroup group = topicService.getConsumerGroup(groupId);
        if (group == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(group);
    }
}
