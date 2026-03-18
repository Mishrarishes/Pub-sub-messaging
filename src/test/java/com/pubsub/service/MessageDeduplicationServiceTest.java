package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.model.PubSubMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("Message Deduplication Service Tests")
class MessageDeduplicationServiceTest {

    @Mock
    private RedisTemplate<String, Object> redisTemplate;

    @Mock
    private ValueOperations<String, Object> valueOperations;

    private PubSubProperties properties;
    private MessageDeduplicationService deduplicationService;

    @BeforeEach
    void setUp() {
        properties = new PubSubProperties();
        properties.getDeduplication().setEnabled(true);
        properties.getDeduplication().setTtlSeconds(3600);
        properties.getDeduplication().setKeyPrefix("pubsub:dedup:");
        properties.getDeduplication().setCachePrefix("pubsub:cache:");
        properties.getDeduplication().setCacheTtlSeconds(1800);

        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        deduplicationService = new MessageDeduplicationService(redisTemplate, properties);
    }

    @Test
    @DisplayName("New message should not be detected as duplicate")
    void newMessageShouldNotBeDuplicate() {
        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-001")
                .topic("orders.created")
                .payload("test payload")
                .build();

        when(valueOperations.setIfAbsent(eq("pubsub:dedup:msg-001"), anyString(), any(Duration.class)))
                .thenReturn(true);

        boolean isDuplicate = deduplicationService.isDuplicate(message);

        assertThat(isDuplicate).isFalse();
        verify(valueOperations).setIfAbsent(eq("pubsub:dedup:msg-001"), anyString(), any(Duration.class));
    }

    @Test
    @DisplayName("Repeated message should be detected as duplicate")
    void repeatedMessageShouldBeDuplicate() {
        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-001")
                .topic("orders.created")
                .payload("test payload")
                .build();

        when(valueOperations.setIfAbsent(eq("pubsub:dedup:msg-001"), anyString(), any(Duration.class)))
                .thenReturn(false);

        boolean isDuplicate = deduplicationService.isDuplicate(message);

        assertThat(isDuplicate).isTrue();
    }

    @Test
    @DisplayName("Deduplication disabled should always return false")
    void deduplicationDisabledShouldNotDetectDuplicates() {
        properties.getDeduplication().setEnabled(false);

        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-001")
                .topic("orders.created")
                .payload("test payload")
                .build();

        boolean isDuplicate = deduplicationService.isDuplicate(message);

        assertThat(isDuplicate).isFalse();
        verifyNoInteractions(valueOperations);
    }

    @Test
    @DisplayName("Should cache message in Redis")
    void shouldCacheMessage() {
        PubSubMessage message = PubSubMessage.builder()
                .messageId("msg-002")
                .topic("orders.created")
                .payload("test payload")
                .build();

        deduplicationService.cacheMessage(message);

        verify(valueOperations).set(
                eq("pubsub:cache:msg-002"),
                eq(message),
                eq(1800L),
                any());
    }

    @Test
    @DisplayName("Should retrieve cached message")
    void shouldRetrieveCachedMessage() {
        PubSubMessage expected = PubSubMessage.builder()
                .messageId("msg-003")
                .topic("orders.created")
                .payload("cached payload")
                .build();

        when(valueOperations.get("pubsub:cache:msg-003")).thenReturn(expected);

        PubSubMessage result = deduplicationService.getCachedMessage("msg-003");

        assertThat(result).isNotNull();
        assertThat(result.getMessageId()).isEqualTo("msg-003");
        assertThat(result.getPayload()).isEqualTo("cached payload");
    }

    @Test
    @DisplayName("Should return null for non-existent cached message")
    void shouldReturnNullForMissingCache() {
        when(valueOperations.get("pubsub:cache:msg-404")).thenReturn(null);

        PubSubMessage result = deduplicationService.getCachedMessage("msg-404");

        assertThat(result).isNull();
    }

    @Test
    @DisplayName("Should remove deduplication entry")
    void shouldRemoveDeduplicationEntry() {
        deduplicationService.removeDeduplicationEntry("msg-005");

        verify(redisTemplate).delete("pubsub:dedup:msg-005");
    }
}
