package com.pubsub.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("PubSubMessage Model Tests")
class PubSubMessageTest {

    @Test
    @DisplayName("Should create message with defaults")
    void shouldCreateWithDefaults() {
        PubSubMessage message = PubSubMessage.builder()
                .topic("orders.created")
                .payload("{\"orderId\": 123}")
                .build();

        assertThat(message.getMessageId()).isNotNull();
        assertThat(message.getTopic()).isEqualTo("orders.created");
        assertThat(message.getDeliveryGuarantee()).isEqualTo(DeliveryGuarantee.AT_LEAST_ONCE);
        assertThat(message.getPriority()).isEqualTo(0);
        assertThat(message.getRetryCount()).isEqualTo(0);
        assertThat(message.getMaxRetries()).isEqualTo(3);
        assertThat(message.getStatus()).isEqualTo(MessageStatus.PENDING);
        assertThat(message.getTimestamp()).isNotNull();
    }

    @Test
    @DisplayName("Should detect expired messages")
    void shouldDetectExpiredMessages() {
        PubSubMessage expired = PubSubMessage.builder()
                .topic("test")
                .payload("data")
                .timestamp(Instant.now().minusSeconds(120))
                .ttlMs(60000) // 60 seconds TTL but created 120s ago
                .build();

        assertThat(expired.isExpired()).isTrue();
    }

    @Test
    @DisplayName("Should not be expired with zero TTL")
    void shouldNotExpireWithZeroTtl() {
        PubSubMessage message = PubSubMessage.builder()
                .topic("test")
                .payload("data")
                .ttlMs(0)
                .build();

        assertThat(message.isExpired()).isFalse();
    }

    @Test
    @DisplayName("Should track retry count")
    void shouldTrackRetryCount() {
        PubSubMessage message = PubSubMessage.builder()
                .topic("test")
                .payload("data")
                .maxRetries(3)
                .build();

        assertThat(message.canRetry()).isTrue();

        message.incrementRetry(); // 1
        message.incrementRetry(); // 2
        message.incrementRetry(); // 3

        assertThat(message.getRetryCount()).isEqualTo(3);
        assertThat(message.canRetry()).isFalse();
    }

    @Test
    @DisplayName("Should support headers")
    void shouldSupportHeaders() {
        PubSubMessage message = PubSubMessage.builder()
                .topic("test")
                .payload("data")
                .headers(Map.of(
                        "content-type", "application/json",
                        "correlation-id", "corr-123"))
                .build();

        assertThat(message.getHeaders()).hasSize(2);
        assertThat(message.getHeaders()).containsEntry("content-type", "application/json");
    }
}
