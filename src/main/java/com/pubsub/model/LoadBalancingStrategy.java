package com.pubsub.model;

/**
 * Load balancing strategies for distributing messages across consumer group members.
 *
 * ROUND_ROBIN:       Distributes messages evenly in circular order.
 * LEAST_CONNECTIONS: Routes to the consumer with fewest active messages.
 * RANDOM:            Randomly selects a consumer from the group.
 */
public enum LoadBalancingStrategy {
    ROUND_ROBIN,
    LEAST_CONNECTIONS,
    RANDOM
}
