package com.pubsub.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("ConsumerGroup Model Tests")
class ConsumerGroupTest {

    @Test
    @DisplayName("Should add and remove members")
    void shouldAddAndRemoveMembers() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("test-group")
                .topicPattern("orders.*")
                .maxMembers(5)
                .build();

        assertThat(group.addMember("member-1")).isTrue();
        assertThat(group.addMember("member-2")).isTrue();
        assertThat(group.getMemberIds()).hasSize(2);

        // Duplicate member should not be added
        assertThat(group.addMember("member-1")).isFalse();
        assertThat(group.getMemberIds()).hasSize(2);

        assertThat(group.removeMember("member-1")).isTrue();
        assertThat(group.getMemberIds()).hasSize(1);
        assertThat(group.getMemberIds()).containsExactly("member-2");
    }

    @Test
    @DisplayName("Should enforce max members limit")
    void shouldEnforceMaxMembersLimit() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("test-group")
                .topicPattern("orders.*")
                .maxMembers(2)
                .build();

        assertThat(group.addMember("member-1")).isTrue();
        assertThat(group.addMember("member-2")).isTrue();
        assertThat(group.addMember("member-3")).isFalse(); // over limit
        assertThat(group.getMemberIds()).hasSize(2);
    }

    @Test
    @DisplayName("Should do round-robin selection")
    void shouldDoRoundRobin() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("test-group")
                .topicPattern("orders.*")
                .build();
        group.getMemberIds().addAll(Arrays.asList("a", "b", "c"));

        // Round-robin cycles through members
        String r1 = group.nextRoundRobin();
        String r2 = group.nextRoundRobin();
        String r3 = group.nextRoundRobin();
        String r4 = group.nextRoundRobin(); // wraps around

        assertThat(r1).isNotNull();
        assertThat(r2).isNotNull();
        assertThat(r3).isNotNull();
        assertThat(r4).isEqualTo(r1); // wraps back
    }

    @Test
    @DisplayName("Should return null for empty group round-robin")
    void shouldReturnNullForEmptyGroupRoundRobin() {
        ConsumerGroup group = ConsumerGroup.builder()
                .groupId("empty")
                .topicPattern("orders.*")
                .build();

        assertThat(group.nextRoundRobin()).isNull();
    }
}
