package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.dto.PublishRequest;
import com.pubsub.dto.PublishResponse;
import com.pubsub.model.DeliveryGuarantee;
import com.pubsub.model.MessageStatus;
import com.pubsub.model.PubSubMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

/**
 * Message publisher service with topic-based routing, delivery guarantees,
 * deduplication, and dead letter queue support.
 *
 * Publishes messages to a RabbitMQ topic exchange where routing keys
 * correspond to topic names, enabling wildcard-based subscription matching.
 */
@Slf4j
@Service
public class MessagePublisherService {

    private final RabbitTemplate rabbitTemplate;
    private final PubSubProperties properties;
    private final MessageDeduplicationService deduplicationService;
    private final MessagingMetricsService metricsService;

    public MessagePublisherService(RabbitTemplate rabbitTemplate,
                                    PubSubProperties properties,
                                    MessageDeduplicationService deduplicationService,
                                    MessagingMetricsService metricsService) {
        this.rabbitTemplate = rabbitTemplate;
        this.properties = properties;
        this.deduplicationService = deduplicationService;
        this.metricsService = metricsService;
    }

    /**
     * Publish a message to the specified topic.
     *
     * Flow:
     * 1. Build PubSubMessage from the request
     * 2. Check deduplication (skip if duplicate)
     * 3. Cache message in Redis
     * 4. Publish to RabbitMQ topic exchange
     * 5. Handle publisher confirms for at-least-once delivery
     */
    public PublishResponse publish(PublishRequest request) {
        long startTime = System.nanoTime();

        // Build the message
        PubSubMessage message = PubSubMessage.builder()
                .messageId(UUID.randomUUID().toString())
                .topic(request.getTopic())
                .payload(request.getPayload())
                .headers(request.getHeaders())
                .deliveryGuarantee(request.getDeliveryGuarantee())
                .priority(request.getPriority())
                .ttlMs(request.getTtlMs())
                .source(request.getSource())
                .timestamp(Instant.now())
                .status(MessageStatus.PENDING)
                .build();

        // Check for duplicate
        if (deduplicationService.isDuplicate(message)) {
            log.info("Duplicate message detected, skipping publish: {}", message.getMessageId());
            metricsService.recordDuplicateMessage();
            return buildResponse(message, "DEDUPLICATED", true);
        }

        // Cache the message in Redis for fast retrieval
        deduplicationService.cacheMessage(message);

        // Publish to RabbitMQ
        try {
            publishToExchange(message);
            message.setStatus(MessageStatus.DELIVERED);
            metricsService.recordPublishedMessage(request.getTopic());
            metricsService.recordPublishLatency(System.nanoTime() - startTime);

            log.info("Published message {} to topic '{}'", message.getMessageId(), message.getTopic());
            return buildResponse(message, "PUBLISHED", false);

        } catch (Exception e) {
            log.error("Failed to publish message {} to topic '{}': {}",
                    message.getMessageId(), message.getTopic(), e.getMessage());
            message.setStatus(MessageStatus.FAILED);
            metricsService.recordFailedMessage(request.getTopic());
            return buildResponse(message, "FAILED", false);
        }
    }

    /**
     * Publish the message to the RabbitMQ topic exchange.
     * Uses publisher confirms for at-least-once delivery guarantee.
     */
    private void publishToExchange(PubSubMessage message) {
        String exchange = properties.getExchange().getName();
        String routingKey = message.getTopic();

        if (message.getDeliveryGuarantee() == DeliveryGuarantee.AT_LEAST_ONCE) {
            // Use correlated publisher confirms
            CorrelationData correlationData = new CorrelationData(message.getMessageId());
            rabbitTemplate.convertAndSend(exchange, routingKey, message, msg -> {
                // Set message priority
                msg.getMessageProperties().setPriority(message.getPriority());
                // Set TTL if specified
                if (message.getTtlMs() > 0) {
                    msg.getMessageProperties().setExpiration(String.valueOf(message.getTtlMs()));
                }
                msg.getMessageProperties().setMessageId(message.getMessageId());
                msg.getMessageProperties().setTimestamp(java.util.Date.from(message.getTimestamp()));
                return msg;
            }, correlationData);

            log.debug("Published with AT_LEAST_ONCE guarantee: {}", message.getMessageId());
        } else {
            // AT_MOST_ONCE: fire-and-forget
            rabbitTemplate.convertAndSend(exchange, routingKey, message, msg -> {
                msg.getMessageProperties().setPriority(message.getPriority());
                if (message.getTtlMs() > 0) {
                    msg.getMessageProperties().setExpiration(String.valueOf(message.getTtlMs()));
                }
                msg.getMessageProperties().setMessageId(message.getMessageId());
                return msg;
            });
            log.debug("Published with AT_MOST_ONCE guarantee: {}", message.getMessageId());
        }
    }

    /**
     * Republish a message (e.g., for retry from DLQ).
     */
    public void republish(PubSubMessage message) {
        publishToExchange(message);
        metricsService.recordPublishedMessage(message.getTopic());
    }

    private PublishResponse buildResponse(PubSubMessage message, String status, boolean deduplicated) {
        return PublishResponse.builder()
                .messageId(message.getMessageId())
                .topic(message.getTopic())
                .status(status)
                .timestamp(message.getTimestamp())
                .deduplicated(deduplicated)
                .build();
    }
}
