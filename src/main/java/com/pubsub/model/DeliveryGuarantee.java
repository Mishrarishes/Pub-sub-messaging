package com.pubsub.model;

/**
 * Configurable delivery guarantees for message processing.
 *
 * AT_LEAST_ONCE: Messages are acknowledged after successful processing.
 *                May result in duplicate delivery if consumer crashes before ack.
 *
 * AT_MOST_ONCE:  Messages are acknowledged immediately upon receipt.
 *                No duplicates, but messages may be lost if consumer crashes.
 */
public enum DeliveryGuarantee {
    AT_LEAST_ONCE,
    AT_MOST_ONCE
}
