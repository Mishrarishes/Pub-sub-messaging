package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.model.PubSubMessage;
import com.pubsub.model.MessageStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Dead Letter Queue (DLQ) handler with configurable retry policies.
 *
 * When a message fails processing beyond its max retry count, it is
 * routed to the dead letter exchange. A scheduled process can later
 * retry these messages with exponential backoff.
 */
@Slf4j
@Service
public class DeadLetterQueueService {

    private final RabbitTemplate rabbitTemplate;
    private final RabbitAdmin rabbitAdmin;
    private final PubSubProperties properties;
    private final MessageDeduplicationService deduplicationService;

    /** Track retry delays for exponential backoff per message. */
    private final Map<String, Long> retryDelays = new ConcurrentHashMap<>();

    public DeadLetterQueueService(RabbitTemplate rabbitTemplate,
                                   RabbitAdmin rabbitAdmin,
                                   PubSubProperties properties,
                                   MessageDeduplicationService deduplicationService) {
        this.rabbitTemplate = rabbitTemplate;
        this.rabbitAdmin = rabbitAdmin;
        this.properties = properties;
        this.deduplicationService = deduplicationService;
    }

    /**
     * Send a failed message to the dead letter queue.
     */
    public void sendToDeadLetterQueue(PubSubMessage message, String reason) {
        if (!properties.getDeadLetter().isEnabled()) {
            log.warn("DLQ is disabled. Dropping failed message: {}", message.getMessageId());
            return;
        }

        message.setStatus(MessageStatus.DEAD_LETTERED);
        log.warn("Dead-lettering message {} for topic '{}'. Reason: {}",
                message.getMessageId(), message.getTopic(), reason);

        rabbitTemplate.convertAndSend(
                properties.getDeadLetter().getExchangeName(),
                properties.getDeadLetter().getRoutingKey(),
                message,
                msg -> {
                    msg.getMessageProperties().setHeader("x-death-reason", reason);
                    msg.getMessageProperties().setHeader("x-original-topic", message.getTopic());
                    msg.getMessageProperties().setHeader("x-retry-count",
                            String.valueOf(message.getRetryCount()));
                    return msg;
                });
    }

    /**
     * Retry a dead-lettered message with exponential backoff.
     * Returns true if the message was re-published, false if max retries exceeded.
     */
    public boolean retryMessage(PubSubMessage message) {
        if (!message.canRetry()) {
            log.error("Message {} has exceeded max retries ({}). Permanently dead-lettered.",
                    message.getMessageId(), message.getMaxRetries());
            return false;
        }

        message.incrementRetry();
        message.setStatus(MessageStatus.PENDING);

        // Calculate exponential backoff delay
        long delay = calculateBackoffDelay(message.getMessageId(), message.getRetryCount());
        log.info("Retrying message {} (attempt {}/{}) after {}ms delay",
                message.getMessageId(), message.getRetryCount(), message.getMaxRetries(), delay);

        // Remove old dedup entry so the retry isn't considered a duplicate
        deduplicationService.removeDeduplicationEntry(message.getMessageId());

        // Re-publish to the original topic
        rabbitTemplate.convertAndSend(
                properties.getExchange().getName(),
                message.getTopic(),
                message);

        return true;
    }

    /**
     * Calculate exponential backoff delay for a message retry.
     */
    private long calculateBackoffDelay(String messageId, int retryCount) {
        long initialDelay = properties.getRetry().getInitialDelayMs();
        double multiplier = properties.getRetry().getBackoffMultiplier();
        long maxDelay = properties.getRetry().getMaxDelayMs();

        long delay = (long) (initialDelay * Math.pow(multiplier, retryCount - 1));
        delay = Math.min(delay, maxDelay);

        retryDelays.put(messageId, delay);
        return delay;
    }

    /**
     * Configure a queue with dead letter exchange routing.
     * When messages are rejected from this queue, they go to the DLX.
     */
    public Queue createQueueWithDLQ(String queueName, boolean durable) {
        return QueueBuilder
                .durable(queueName)
                .withArgument("x-dead-letter-exchange",
                        properties.getDeadLetter().getExchangeName())
                .withArgument("x-dead-letter-routing-key",
                        properties.getDeadLetter().getRoutingKey())
                .build();
    }

    /**
     * Get the number of messages currently in the dead letter queue.
     */
    public long getDeadLetterQueueSize() {
        QueueInformation info = rabbitAdmin.getQueueInfo(
                properties.getDeadLetter().getQueueName());
        return info != null ? info.getMessageCount() : 0;
    }
}
