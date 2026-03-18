package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.dto.TopicCreateRequest;
import com.pubsub.model.ConsumerGroup;
import com.pubsub.model.DeliveryGuarantee;
import com.pubsub.model.Subscription;
import com.pubsub.model.Topic;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.rabbit.core.RabbitAdmin;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("Topic Service Tests")
class TopicServiceTest {

    @Mock
    private RabbitAdmin rabbitAdmin;

    @Mock
    private DeadLetterQueueService dlqService;

    private PubSubProperties properties;
    private TopicService topicService;

    @BeforeEach
    void setUp() {
        properties = new PubSubProperties();
        topicService = new TopicService(rabbitAdmin, properties, dlqService);
    }

    // ─── Topic CRUD Tests ───

    @Test
    @DisplayName("Should create a new topic")
    void shouldCreateTopic() {
        TopicCreateRequest request = TopicCreateRequest.builder()
                .name("orders.created")
                .description("Order creation events")
                .durable(true)
                .build();

        Topic topic = topicService.createTopic(request);

        assertThat(topic).isNotNull();
        assertThat(topic.getName()).isEqualTo("orders.created");
        assertThat(topic.getDescription()).isEqualTo("Order creation events");
        assertThat(topic.isDurable()).isTrue();
    }

    @Test
    @DisplayName("Should not duplicate existing topic")
    void shouldNotDuplicateExistingTopic() {
        TopicCreateRequest request = TopicCreateRequest.builder()
                .name("orders.created")
                .build();

        Topic first = topicService.createTopic(request);
        Topic second = topicService.createTopic(request);

        assertThat(first).isEqualTo(second);
        assertThat(topicService.listTopics()).hasSize(1);
    }

    @Test
    @DisplayName("Should delete topic")
    void shouldDeleteTopic() {
        topicService.createTopic(TopicCreateRequest.builder().name("temp.topic").build());
        assertThat(topicService.listTopics()).hasSize(1);

        boolean deleted = topicService.deleteTopic("temp.topic");

        assertThat(deleted).isTrue();
        assertThat(topicService.listTopics()).isEmpty();
    }

    @Test
    @DisplayName("Should list all topics")
    void shouldListAllTopics() {
        topicService.createTopic(TopicCreateRequest.builder().name("orders.created").build());
        topicService.createTopic(TopicCreateRequest.builder().name("orders.updated").build());
        topicService.createTopic(TopicCreateRequest.builder().name("payments.processed").build());

        List<Topic> topics = topicService.listTopics();

        assertThat(topics).hasSize(3);
    }

    // ─── Topic Pattern Matching Tests ───

    @ParameterizedTest
    @DisplayName("Wildcard pattern matching should work correctly")
    @CsvSource({
            "orders.created, orders.created, true",
            "orders.created, orders.*, true",
            "orders.created, orders.#, true",
            "orders.created.us, orders.#, true",
            "orders.created.us, orders.*, false",
            "orders.created, payments.*, false",
            "orders.created, #, true",
            "orders.created.us.east, orders.#, true",
            "orders.created, *.created, true",
            "orders.created, *.*, true",
            "a.b.c, a.*.c, true",
            "a.b.c, a.*.d, false"
    })
    void wildcardPatternMatchingShouldWork(String topicName, String pattern, boolean expected) {
        assertThat(topicService.matchesTopicPattern(topicName, pattern)).isEqualTo(expected);
    }

    // ─── Subscription Tests ───

    @Test
    @DisplayName("Should create subscription with queue and binding")
    void shouldCreateSubscription() {
        when(dlqService.createQueueWithDLQ(anyString(), anyBoolean()))
                .thenReturn(new org.springframework.amqp.core.Queue("test-queue"));

        Subscription sub = Subscription.builder()
                .subscriptionId("sub-001")
                .topicPattern("orders.*")
                .deliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .durable(true)
                .build();

        Subscription result = topicService.createSubscription(sub);

        assertThat(result).isNotNull();
        assertThat(result.getSubscriptionId()).isEqualTo("sub-001");
        verify(rabbitAdmin).declareQueue(any());
        verify(rabbitAdmin).declareBinding(any());
    }

    @Test
    @DisplayName("Should find matching subscriptions for a topic")
    void shouldFindMatchingSubscriptions() {
        when(dlqService.createQueueWithDLQ(anyString(), anyBoolean()))
                .thenReturn(new org.springframework.amqp.core.Queue("test-queue"));

        topicService.createSubscription(Subscription.builder()
                .subscriptionId("sub-1").topicPattern("orders.*").build());
        topicService.createSubscription(Subscription.builder()
                .subscriptionId("sub-2").topicPattern("orders.#").build());
        topicService.createSubscription(Subscription.builder()
                .subscriptionId("sub-3").topicPattern("payments.*").build());

        List<Subscription> matching = topicService.findMatchingSubscriptions("orders.created");

        assertThat(matching).hasSize(2);
    }

    // ─── Consumer Group Tests ───

    @Test
    @DisplayName("Should create and manage consumer group")
    void shouldManageConsumerGroup() {
        ConsumerGroup group = topicService.getOrCreateConsumerGroup("order-processors", "orders.*");

        assertThat(group).isNotNull();
        assertThat(group.getGroupId()).isEqualTo("order-processors");

        topicService.addGroupMember("order-processors", "member-1");
        topicService.addGroupMember("order-processors", "member-2");

        ConsumerGroup updated = topicService.getConsumerGroup("order-processors");
        assertThat(updated.getMemberIds()).containsExactly("member-1", "member-2");

        topicService.removeGroupMember("order-processors", "member-1");
        assertThat(updated.getMemberIds()).containsExactly("member-2");
    }

    @Test
    @DisplayName("Should list all consumer groups")
    void shouldListConsumerGroups() {
        topicService.getOrCreateConsumerGroup("group-1", "orders.*");
        topicService.getOrCreateConsumerGroup("group-2", "payments.*");

        List<ConsumerGroup> groups = topicService.listConsumerGroups();

        assertThat(groups).hasSize(2);
    }
}
