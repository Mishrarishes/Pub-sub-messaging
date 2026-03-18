package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.model.ConsumerGroup;
import com.pubsub.model.LoadBalancingStrategy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Load balancer for distributing messages across consumer group members.
 * Supports round-robin, least-connections, and random strategies.
 */
@Slf4j
@Service
public class LoadBalancerService {

    /** Tracks active connection count per consumer for least-connections strategy. */
    private final Map<String, AtomicInteger> activeConnections = new ConcurrentHashMap<>();

    /** Round-robin counters per consumer group. */
    private final Map<String, AtomicInteger> roundRobinCounters = new ConcurrentHashMap<>();

    private final PubSubProperties properties;

    public LoadBalancerService(PubSubProperties properties) {
        this.properties = properties;
    }

    /**
     * Select the next consumer from a group based on its load balancing strategy.
     *
     * @param group the consumer group
     * @return the selected member ID, or null if the group is empty
     */
    public String selectConsumer(ConsumerGroup group) {
        List<String> members = group.getMemberIds();
        if (members == null || members.isEmpty()) {
            log.warn("No members in consumer group: {}", group.getGroupId());
            return null;
        }

        return switch (group.getLoadBalancingStrategy()) {
            case ROUND_ROBIN -> selectRoundRobin(group.getGroupId(), members);
            case LEAST_CONNECTIONS -> selectLeastConnections(members);
            case RANDOM -> selectRandom(members);
        };
    }

    /**
     * Round-robin: distributes messages evenly in circular order.
     */
    private String selectRoundRobin(String groupId, List<String> members) {
        AtomicInteger counter = roundRobinCounters.computeIfAbsent(
                groupId, k -> new AtomicInteger(0));
        int index = Math.abs(counter.getAndIncrement() % members.size());
        String selected = members.get(index);
        log.debug("Round-robin selected consumer '{}' for group '{}'", selected, groupId);
        return selected;
    }

    /**
     * Least-connections: routes to the consumer with fewest active messages.
     */
    private String selectLeastConnections(List<String> members) {
        String selected = members.stream()
                .min(Comparator.comparingInt(m ->
                        activeConnections.getOrDefault(m, new AtomicInteger(0)).get()))
                .orElse(members.getFirst());
        log.debug("Least-connections selected consumer '{}'", selected);
        return selected;
    }

    /**
     * Random: randomly selects a consumer.
     */
    private String selectRandom(List<String> members) {
        int index = ThreadLocalRandom.current().nextInt(members.size());
        String selected = members.get(index);
        log.debug("Random selected consumer '{}'", selected);
        return selected;
    }

    /**
     * Increment the active connection count for a consumer.
     * Called when a message is dispatched to a consumer.
     */
    public void incrementConnections(String consumerId) {
        activeConnections.computeIfAbsent(consumerId, k -> new AtomicInteger(0))
                .incrementAndGet();
    }

    /**
     * Decrement the active connection count for a consumer.
     * Called when a consumer finishes processing a message.
     */
    public void decrementConnections(String consumerId) {
        AtomicInteger count = activeConnections.get(consumerId);
        if (count != null && count.get() > 0) {
            count.decrementAndGet();
        }
    }

    /**
     * Get the current active connection count for a consumer.
     */
    public int getConnectionCount(String consumerId) {
        AtomicInteger count = activeConnections.get(consumerId);
        return count != null ? count.get() : 0;
    }

    /**
     * Remove a consumer from tracking (when they leave a group).
     */
    public void removeConsumer(String consumerId) {
        activeConnections.remove(consumerId);
    }

    /**
     * Reset the round-robin counter for a group.
     */
    public void resetGroupCounter(String groupId) {
        roundRobinCounters.remove(groupId);
    }
}
