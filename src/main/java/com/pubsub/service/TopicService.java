package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.dto.TopicCreateRequest;
import com.pubsub.model.ConsumerGroup;
import com.pubsub.model.Subscription;
import com.pubsub.model.Topic;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Manages topics, subscriptions, and consumer groups.
 * Handles dynamic creation of RabbitMQ exchanges, queues, and bindings.
 * Supports wildcard topic patterns ('*' and '#') for flexible routing.
 */
@Slf4j
@Service
public class TopicService {

    private final RabbitAdmin rabbitAdmin;
    private final PubSubProperties properties;
    private final DeadLetterQueueService dlqService;

    /** Registry of all topics. */
    private final Map<String, Topic> topics = new ConcurrentHashMap<>();

    /** Registry of all subscriptions by subscription ID. */
    private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();

    /** Registry of consumer groups by group ID. */
    private final Map<String, ConsumerGroup> consumerGroups = new ConcurrentHashMap<>();

    public TopicService(RabbitAdmin rabbitAdmin,
                        PubSubProperties properties,
                        DeadLetterQueueService dlqService) {
        this.rabbitAdmin = rabbitAdmin;
        this.properties = properties;
        this.dlqService = dlqService;
    }

    // ───────────── Topic Management ─────────────

    /**
     * Create a new topic. Declares the corresponding RabbitMQ exchange binding.
     */
    public Topic createTopic(TopicCreateRequest request) {
        String topicName = request.getName();
        if (topics.containsKey(topicName)) {
            log.info("Topic '{}' already exists", topicName);
            return topics.get(topicName);
        }

        Topic topic = Topic.builder()
                .name(topicName)
                .description(request.getDescription())
                .durable(request.isDurable())
                .autoDelete(request.isAutoDelete())
                .defaultDeliveryGuarantee(request.getDefaultDeliveryGuarantee())
                .maxMessageSize(request.getMaxMessageSize())
                .createdAt(Instant.now())
                .build();

        topics.put(topicName, topic);
        log.info("Created topic: {}", topicName);
        return topic;
    }

    /**
     * Delete a topic and remove all its subscriptions.
     */
    public boolean deleteTopic(String topicName) {
        Topic topic = topics.remove(topicName);
        if (topic == null) return false;

        // Remove all subscriptions for this topic
        subscriptions.entrySet().removeIf(entry ->
                matchesTopicPattern(topicName, entry.getValue().getTopicPattern()));

        log.info("Deleted topic: {}", topicName);
        return true;
    }

    /**
     * Get a topic by name.
     */
    public Topic getTopic(String topicName) {
        return topics.get(topicName);
    }

    /**
     * List all registered topics.
     */
    public List<Topic> listTopics() {
        return new ArrayList<>(topics.values());
    }

    // ───────────── Subscription Management ─────────────

    /**
     * Create a subscription. Declares a RabbitMQ queue bound to the topic exchange.
     * If a consumer group is specified, the queue is shared among group members.
     */
    public Subscription createSubscription(Subscription subscription) {
        String queueName = buildQueueName(subscription);

        // Create queue with DLQ support
        org.springframework.amqp.core.Queue queue = dlqService.createQueueWithDLQ(queueName, subscription.isDurable());
        rabbitAdmin.declareQueue(queue);

        // Bind queue to the topic exchange with the topic pattern
        Binding binding = BindingBuilder
                .bind(queue)
                .to(new TopicExchange(properties.getExchange().getName()))
                .with(subscription.getTopicPattern());
        rabbitAdmin.declareBinding(binding);

        subscriptions.put(subscription.getSubscriptionId(), subscription);

        // Update topic subscription count
        topics.values().stream()
                .filter(t -> matchesTopicPattern(t.getName(), subscription.getTopicPattern()))
                .forEach(t -> t.setSubscriptionCount(t.getSubscriptionCount() + 1));

        log.info("Created subscription '{}' for pattern '{}' (queue: {})",
                subscription.getSubscriptionId(), subscription.getTopicPattern(), queueName);

        return subscription;
    }

    /**
     * Remove a subscription and its queue.
     */
    public boolean removeSubscription(String subscriptionId) {
        Subscription sub = subscriptions.remove(subscriptionId);
        if (sub == null) return false;

        String queueName = buildQueueName(sub);
        rabbitAdmin.deleteQueue(queueName);

        log.info("Removed subscription: {}", subscriptionId);
        return true;
    }

    /**
     * Get a subscription by ID.
     */
    public Subscription getSubscription(String subscriptionId) {
        return subscriptions.get(subscriptionId);
    }

    /**
     * List all subscriptions.
     */
    public List<Subscription> listSubscriptions() {
        return new ArrayList<>(subscriptions.values());
    }

    // ───────────── Consumer Group Management ─────────────

    /**
     * Create or get an existing consumer group.
     */
    public ConsumerGroup getOrCreateConsumerGroup(String groupId, String topicPattern) {
        return consumerGroups.computeIfAbsent(groupId, k -> {
            log.info("Creating consumer group: {}", groupId);
            return ConsumerGroup.builder()
                    .groupId(groupId)
                    .topicPattern(topicPattern)
                    .createdAt(Instant.now())
                    .build();
        });
    }

    /**
     * Add a member to a consumer group.
     */
    public boolean addGroupMember(String groupId, String memberId) {
        ConsumerGroup group = consumerGroups.get(groupId);
        if (group == null) {
            log.warn("Consumer group not found: {}", groupId);
            return false;
        }
        boolean added = group.addMember(memberId);
        if (added) {
            log.info("Added member '{}' to group '{}'", memberId, groupId);
        }
        return added;
    }

    /**
     * Remove a member from a consumer group.
     */
    public boolean removeGroupMember(String groupId, String memberId) {
        ConsumerGroup group = consumerGroups.get(groupId);
        if (group == null) return false;
        return group.removeMember(memberId);
    }

    /**
     * Get a consumer group by ID.
     */
    public ConsumerGroup getConsumerGroup(String groupId) {
        return consumerGroups.get(groupId);
    }

    /**
     * List all consumer groups.
     */
    public List<ConsumerGroup> listConsumerGroups() {
        return new ArrayList<>(consumerGroups.values());
    }

    // ───────────── Topic Pattern Matching ─────────────

    /**
     * Check if a topic name matches a pattern.
     * Supports RabbitMQ-style wildcards:
     *   '*' matches exactly one word
     *   '#' matches zero or more words
     *   Words are delimited by '.'
     */
    public boolean matchesTopicPattern(String topicName, String pattern) {
        if (pattern.equals("#") || pattern.equals(topicName)) return true;

        String[] topicParts = topicName.split("\\.");
        String[] patternParts = pattern.split("\\.");

        return matchParts(topicParts, 0, patternParts, 0);
    }

    private boolean matchParts(String[] topic, int ti, String[] pattern, int pi) {
        // Both exhausted: match
        if (ti == topic.length && pi == pattern.length) return true;
        // Pattern exhausted but topic remains: no match
        if (pi == pattern.length) return false;

        // '#' matches zero or more words
        if (pattern[pi].equals("#")) {
            // '#' at end matches everything
            if (pi == pattern.length - 1) return true;
            // Try matching '#' as 0, 1, 2, ... words
            for (int i = ti; i <= topic.length; i++) {
                if (matchParts(topic, i, pattern, pi + 1)) return true;
            }
            return false;
        }

        // Topic exhausted but pattern remains (and pattern isn't '#')
        if (ti == topic.length) return false;

        // '*' matches exactly one word
        if (pattern[pi].equals("*") || pattern[pi].equals(topic[ti])) {
            return matchParts(topic, ti + 1, pattern, pi + 1);
        }

        return false;
    }

    /**
     * Find all subscriptions matching a given topic name.
     */
    public List<Subscription> findMatchingSubscriptions(String topicName) {
        return subscriptions.values().stream()
                .filter(sub -> matchesTopicPattern(topicName, sub.getTopicPattern()))
                .collect(Collectors.toList());
    }

    // ───────────── Helper Methods ─────────────

    /**
     * Build the RabbitMQ queue name for a subscription.
     * Consumer group subscriptions share a single queue; individual subscriptions get unique queues.
     */
    private String buildQueueName(Subscription subscription) {
        if (subscription.getConsumerGroup() != null && !subscription.getConsumerGroup().isEmpty()) {
            return "pubsub.group." + subscription.getConsumerGroup();
        }
        return "pubsub.sub." + subscription.getSubscriptionId();
    }

    /**
     * Get the queue name for a subscription.
     */
    public String getQueueName(Subscription subscription) {
        return buildQueueName(subscription);
    }
}
