package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.dto.SubscribeRequest;
import com.pubsub.dto.SubscribeResponse;
import com.pubsub.model.*;
import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Message consumer service supporting:
 * - Individual subscriptions to topic patterns
 * - Consumer group subscriptions with load-balanced delivery
 * - Configurable delivery guarantees (at-least-once / at-most-once)
 * - Dynamic listener container management
 * - Manual acknowledgment for reliable processing
 */
@Slf4j
@Service
public class MessageConsumerService {

    private final ConnectionFactory connectionFactory;
    private final MessageConverter messageConverter;
    private final TopicService topicService;
    private final LoadBalancerService loadBalancerService;
    private final MessageDeduplicationService deduplicationService;
    private final DeadLetterQueueService dlqService;
    private final MessagingMetricsService metricsService;
    private final PubSubProperties properties;

    /** Active listener containers by subscription ID. */
    private final Map<String, SimpleMessageListenerContainer> listeners = new ConcurrentHashMap<>();

    /** Registered message handlers by subscription ID. */
    private final Map<String, Consumer<PubSubMessage>> messageHandlers = new ConcurrentHashMap<>();

    /** In-memory log of received messages (for API retrieval). */
    private final Map<String, List<PubSubMessage>> receivedMessages = new ConcurrentHashMap<>();

    public MessageConsumerService(ConnectionFactory connectionFactory,
                                   MessageConverter messageConverter,
                                   TopicService topicService,
                                   LoadBalancerService loadBalancerService,
                                   MessageDeduplicationService deduplicationService,
                                   DeadLetterQueueService dlqService,
                                   MessagingMetricsService metricsService,
                                   PubSubProperties properties) {
        this.connectionFactory = connectionFactory;
        this.messageConverter = messageConverter;
        this.topicService = topicService;
        this.loadBalancerService = loadBalancerService;
        this.deduplicationService = deduplicationService;
        this.dlqService = dlqService;
        this.metricsService = metricsService;
        this.properties = properties;
    }

    /**
     * Subscribe to a topic pattern. Creates a queue, binds it to the exchange,
     * and starts a listener container to consume messages.
     *
     * If a consumer group is specified, the queue is shared across group members
     * and messages are load-balanced.
     */
    public SubscribeResponse subscribe(SubscribeRequest request) {
        String subscriptionId = UUID.randomUUID().toString();

        // Build subscription model
        Subscription subscription = Subscription.builder()
                .subscriptionId(subscriptionId)
                .topicPattern(request.getTopicPattern())
                .consumerGroup(request.getConsumerGroup())
                .deliveryGuarantee(request.getDeliveryGuarantee())
                .prefetchCount(request.getPrefetchCount())
                .callbackUrl(request.getCallbackUrl())
                .durable(true)
                .active(true)
                .createdAt(Instant.now())
                .build();

        // Register subscription (creates queue + binding in RabbitMQ)
        topicService.createSubscription(subscription);

        // Handle consumer group
        String consumerGroup = request.getConsumerGroup();
        if (consumerGroup != null && !consumerGroup.isEmpty()) {
            ConsumerGroup group = topicService.getOrCreateConsumerGroup(
                    consumerGroup, request.getTopicPattern());
            group.setLoadBalancingStrategy(request.getLoadBalancingStrategy());
            topicService.addGroupMember(consumerGroup, subscriptionId);
        }

        // Start the listener
        String queueName = topicService.getQueueName(subscription);
        startListener(subscriptionId, queueName, subscription);

        metricsService.incrementActiveConsumers();
        metricsService.setActiveSubscriptions(listeners.size());

        log.info("Subscribed '{}' to pattern '{}' (group: {}, queue: {})",
                subscriptionId, request.getTopicPattern(), consumerGroup, queueName);

        return SubscribeResponse.builder()
                .subscriptionId(subscriptionId)
                .topicPattern(request.getTopicPattern())
                .consumerGroup(consumerGroup)
                .queueName(queueName)
                .status("ACTIVE")
                .createdAt(subscription.getCreatedAt())
                .build();
    }

    /**
     * Unsubscribe and stop the listener for a subscription.
     */
    public boolean unsubscribe(String subscriptionId) {
        SimpleMessageListenerContainer container = listeners.remove(subscriptionId);
        if (container != null) {
            container.stop();
        }

        Subscription sub = topicService.getSubscription(subscriptionId);
        if (sub != null && sub.getConsumerGroup() != null) {
            topicService.removeGroupMember(sub.getConsumerGroup(), subscriptionId);
        }

        boolean removed = topicService.removeSubscription(subscriptionId);
        if (removed) {
            messageHandlers.remove(subscriptionId);
            metricsService.decrementActiveConsumers();
            metricsService.setActiveSubscriptions(listeners.size());
            log.info("Unsubscribed: {}", subscriptionId);
        }
        return removed;
    }

    /**
     * Register a custom message handler for a subscription.
     */
    public void registerHandler(String subscriptionId, Consumer<PubSubMessage> handler) {
        messageHandlers.put(subscriptionId, handler);
    }

    /**
     * Get messages received by a subscription.
     */
    public List<PubSubMessage> getReceivedMessages(String subscriptionId) {
        return receivedMessages.getOrDefault(subscriptionId, Collections.emptyList());
    }

    /**
     * Start a RabbitMQ listener container for a subscription.
     */
    private void startListener(String subscriptionId, String queueName, Subscription subscription) {
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.setQueueNames(queueName);
        container.setPrefetchCount(subscription.getPrefetchCount());
        container.setConcurrentConsumers(1);
        container.setMaxConcurrentConsumers(5);

        // Configure acknowledgment mode based on delivery guarantee
        if (subscription.getDeliveryGuarantee() == DeliveryGuarantee.AT_LEAST_ONCE) {
            container.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        } else {
            container.setAcknowledgeMode(AcknowledgeMode.AUTO);
        }

        // Set the message listener with channel-aware handling
        ChannelAwareMessageListener listener = (message, channel) -> {
            long startTime = System.nanoTime();
            try {
                Object converted = messageConverter.fromMessage(message);
                if (converted instanceof PubSubMessage pubSubMessage) {
                    processMessage(subscriptionId, pubSubMessage, subscription);

                    // Manual ACK for at-least-once
                    if (subscription.getDeliveryGuarantee() == DeliveryGuarantee.AT_LEAST_ONCE
                            && channel != null) {
                        channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
                    }

                    metricsService.recordConsumedMessage(
                            pubSubMessage.getTopic(), subscription.getConsumerGroup());
                    metricsService.recordConsumeLatency(System.nanoTime() - startTime);
                }
            } catch (Exception e) {
                log.error("Error processing message on subscription '{}': {}",
                        subscriptionId, e.getMessage());

                if (subscription.getDeliveryGuarantee() == DeliveryGuarantee.AT_LEAST_ONCE
                        && channel != null) {
                    // Reject and don't requeue (goes to DLQ)
                    channel.basicNack(message.getMessageProperties().getDeliveryTag(),
                            false, false);
                }
                metricsService.recordFailedMessage(subscription.getTopicPattern());
            }
        };
        container.setMessageListener(listener);

        container.start();
        listeners.put(subscriptionId, container);
        log.debug("Started listener for subscription '{}' on queue '{}'", subscriptionId, queueName);
    }

    /**
     * Process an incoming message: deduplication check, handler invocation, storage.
     */
    private void processMessage(String subscriptionId, PubSubMessage message, Subscription subscription) {
        // Check for duplicate
        if (deduplicationService.isDuplicate(message)) {
            log.debug("Duplicate message skipped in consumer: {}", message.getMessageId());
            message.setStatus(MessageStatus.DEDUPLICATED);
            metricsService.recordDuplicateMessage();
            return;
        }

        // Check if expired
        if (message.isExpired()) {
            log.info("Expired message discarded: {}", message.getMessageId());
            return;
        }

        message.setStatus(MessageStatus.ACKNOWLEDGED);

        // Invoke custom handler if registered
        Consumer<PubSubMessage> handler = messageHandlers.get(subscriptionId);
        if (handler != null) {
            handler.accept(message);
        }

        // Store in received messages log
        receivedMessages.computeIfAbsent(subscriptionId, k -> Collections.synchronizedList(new ArrayList<>()))
                .add(message);

        log.debug("Processed message {} on subscription '{}'", message.getMessageId(), subscriptionId);
    }

    /**
     * Get the count of active listeners/subscriptions.
     */
    public int getActiveListenerCount() {
        return listeners.size();
    }
}
