package com.pubsub.model;

/**
 * Represents the current status of a message in the system.
 */
public enum MessageStatus {
    PENDING,
    DELIVERED,
    ACKNOWLEDGED,
    FAILED,
    DEAD_LETTERED,
    DEDUPLICATED
}
