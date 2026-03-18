package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import com.pubsub.model.ConsumerGroup;
import com.pubsub.model.LoadBalancingStrategy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Load Balancer Service Tests")
class LoadBalancerServiceTest {

    private LoadBalancerService loadBalancerService;

    @BeforeEach
    void setUp() {
        PubSubProperties properties = new PubSubProperties();
        loadBalancerService = new LoadBalancerService(properties);
    }

    @Test
    @DisplayName("Round-robin should distribute messages evenly")
    void roundRobinShouldDistributeEvenly() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("test-group")
                .topicPattern("orders.*")
                .loadBalancingStrategy(LoadBalancingStrategy.ROUND_ROBIN)
                .build();
        group.getMemberIds().addAll(Arrays.asList("consumer-1", "consumer-2", "consumer-3"));

        // Select consumers in round-robin fashion
        String first = loadBalancerService.selectConsumer(group);
        String second = loadBalancerService.selectConsumer(group);
        String third = loadBalancerService.selectConsumer(group);
        String fourth = loadBalancerService.selectConsumer(group); // wraps around

        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        assertThat(third).isNotNull();
        // All three consumers should be selected in the first round
        Set<String> selected = new HashSet<>(Arrays.asList(first, second, third));
        assertThat(selected).hasSize(3);
        // Fourth should wrap around
        assertThat(fourth).isIn("consumer-1", "consumer-2", "consumer-3");
    }

    @Test
    @DisplayName("Least-connections should route to consumer with fewest connections")
    void leastConnectionsShouldRouteToLeastLoaded() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("test-group-lc")
                .topicPattern("orders.*")
                .loadBalancingStrategy(LoadBalancingStrategy.LEAST_CONNECTIONS)
                .build();
        group.getMemberIds().addAll(Arrays.asList("consumer-1", "consumer-2", "consumer-3"));

        // Simulate connections
        loadBalancerService.incrementConnections("consumer-1");
        loadBalancerService.incrementConnections("consumer-1");
        loadBalancerService.incrementConnections("consumer-2");
        // consumer-3 has 0 connections

        String selected = loadBalancerService.selectConsumer(group);

        assertThat(selected).isEqualTo("consumer-3");
    }

    @Test
    @DisplayName("Random should select a valid consumer")
    void randomShouldSelectValidConsumer() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("test-group-rand")
                .topicPattern("orders.*")
                .loadBalancingStrategy(LoadBalancingStrategy.RANDOM)
                .build();
        group.getMemberIds().addAll(Arrays.asList("consumer-1", "consumer-2", "consumer-3"));

        String selected = loadBalancerService.selectConsumer(group);

        assertThat(selected).isIn("consumer-1", "consumer-2", "consumer-3");
    }

    @Test
    @DisplayName("Empty group should return null")
    void emptyGroupShouldReturnNull() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("empty-group")
                .topicPattern("orders.*")
                .loadBalancingStrategy(LoadBalancingStrategy.ROUND_ROBIN)
                .build();

        String selected = loadBalancerService.selectConsumer(group);

        assertThat(selected).isNull();
    }

    @Test
    @DisplayName("Incrementing and decrementing connections should track properly")
    void connectionTrackingShouldWork() {
        loadBalancerService.incrementConnections("consumer-X");
        loadBalancerService.incrementConnections("consumer-X");
        assertThat(loadBalancerService.getConnectionCount("consumer-X")).isEqualTo(2);

        loadBalancerService.decrementConnections("consumer-X");
        assertThat(loadBalancerService.getConnectionCount("consumer-X")).isEqualTo(1);

        loadBalancerService.removeConsumer("consumer-X");
        assertThat(loadBalancerService.getConnectionCount("consumer-X")).isEqualTo(0);
    }
}
