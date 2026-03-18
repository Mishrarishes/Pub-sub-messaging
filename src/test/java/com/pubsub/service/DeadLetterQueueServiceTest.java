package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.model.MessageStatus;
import com.pubsub.model.PubSubMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.core.MessagePostProcessor;

@ExtendWith(MockitoExtension.class)
@DisplayName("Dead Letter Queue Service Tests")
class DeadLetterQueueServiceTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private RabbitAdmin rabbitAdmin;

    @Mock
    private MessageDeduplicationService deduplicationService;

    private PubSubProperties properties;
    private DeadLetterQueueService dlqService;

    @BeforeEach
    void setUp() {
        properties = new PubSubProperties();
        dlqService = new DeadLetterQueueService(rabbitTemplate, rabbitAdmin, properties, deduplicationService);
    }

    @Test
    @DisplayName("Should send message to DLQ")
    void shouldSendMessageToDLQ() {
        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-fail-001")
                .topic("orders.created")
                .payload("failed payload")
                .build();

        dlqService.sendToDeadLetterQueue(message, "Processing error");

        assertThat(message.getStatus()).isEqualTo(MessageStatus.DEAD_LETTERED);
        verify(rabbitTemplate).convertAndSend(
                eq("pubsub.dlx.exchange"),
                eq("dead-letter"),
                eq(message),
                any(MessagePostProcessor.class));
    }

    @Test
    @DisplayName("Should not send to DLQ when disabled")
    void shouldNotSendWhenDisabled() {
        properties.getDeadLetter().setEnabled(false);

        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-001")
                .topic("test")
                .payload("data")
                .build();

        dlqService.sendToDeadLetterQueue(message, "Test reason");

        verifyNoInteractions(rabbitTemplate);
    }

    @Test
    @DisplayName("Should retry message within max retries")
    void shouldRetryMessage() {
        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-retry-001")
                .topic("orders.created")
                .payload("retry payload")
                .maxRetries(3)
                .retryCount(0)
                .build();

        boolean retried = dlqService.retryMessage(message);

        assertThat(retried).isTrue();
        assertThat(message.getRetryCount()).isEqualTo(1);
        assertThat(message.getStatus()).isEqualTo(MessageStatus.PENDING);
        verify(deduplicationService).removeDeduplicationEntry("msg-retry-001");
        verify(rabbitTemplate).convertAndSend(
                eq("pubsub.topic.exchange"),
                eq("orders.created"),
                eq(message));
    }

    @Test
    @DisplayName("Should not retry when max retries exceeded")
    void shouldNotRetryWhenMaxExceeded() {
        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-retry-002")
                .topic("orders.created")
                .payload("data")
                .maxRetries(3)
                .retryCount(3)
                .build();

        boolean retried = dlqService.retryMessage(message);

        assertThat(retried).isFalse();
        verifyNoInteractions(rabbitTemplate);
    }

    @Test
    @DisplayName("Should get DLQ size")
    void shouldGetDLQSize() {
        when(rabbitAdmin.getQueueInfo("pubsub.dlq"))
                .thenReturn(new QueueInformation("pubsub.dlq", 5, 2));

        long size = dlqService.getDeadLetterQueueSize();

        assertThat(size).isEqualTo(5);
    }

    @Test
    @DisplayName("Should return 0 when DLQ info not available")
    void shouldReturn0WhenDLQInfoUnavailable() {
        when(rabbitAdmin.getQueueInfo("pubsub.dlq")).thenReturn(null);

        long size = dlqService.getDeadLetterQueueSize();

        assertThat(size).isEqualTo(0);
    }
}
