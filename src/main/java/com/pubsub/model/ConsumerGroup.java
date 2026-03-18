package com.pubsub.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Represents a consumer group for load-balanced message delivery.
 * Messages published to a topic are distributed across group members
 * according to the configured load balancing strategy.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumerGroup implements Serializable {

    /** Unique group identifier. */
    private String groupId;

    /** Topic pattern this group subscribes to. */
    private String topicPattern;

    /** Strategy used to distribute messages among group members. */
    @Builder.Default
    private LoadBalancingStrategy loadBalancingStrategy = LoadBalancingStrategy.ROUND_ROBIN;

    /** List of active member IDs in this group. */
    @Builder.Default
    private List<String> memberIds = new CopyOnWriteArrayList<>();

    /** Current round-robin index (used internally). */
    @Builder.Default
    private int currentIndex = 0;

    /** Delivery guarantee for this group. */
    @Builder.Default
    private DeliveryGuarantee deliveryGuarantee = DeliveryGuarantee.AT_LEAST_ONCE;

    /** Maximum number of members allowed. */
    @Builder.Default
    private int maxMembers = 100;

    /** Timestamp when the group was created. */
    @Builder.Default
    private Instant createdAt = Instant.now();

    /**
     * Add a member to this consumer group.
     */
    public boolean addMember(String memberId) {
        if (memberIds.size() >= maxMembers) return false;
        if (memberIds.contains(memberId)) return false;
        return memberIds.add(memberId);
    }

    /**
     * Remove a member from this consumer group.
     */
    public boolean removeMember(String memberId) {
        return memberIds.remove(memberId);
    }

    /**
     * Get the next member based on the round-robin strategy.
     */
    public String nextRoundRobin() {
        if (memberIds.isEmpty()) return null;
        currentIndex = (currentIndex + 1) % memberIds.size();
        return memberIds.get(currentIndex);
    }
}
