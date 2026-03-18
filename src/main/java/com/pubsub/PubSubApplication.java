package com.pubsub;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Distributed Publish-Subscribe Messaging System
 *
 * A lightweight pub-sub messaging system supporting:
 * - Topic-based routing with wildcard patterns
 * - Persistent message queues via RabbitMQ
 * - Configurable delivery guarantees (at-least-once / at-most-once)
 * - Connection pooling and heartbeat mechanisms
 * - Consumer group load balancing (round-robin, least-connections, random)
 * - Redis-based message caching and deduplication
 * - Dead letter queues with configurable retry policies
 * - Metrics and monitoring via Micrometer/Prometheus
 */
@SpringBootApplication
@EnableScheduling
public class PubSubApplication {

    public static void main(String[] args) {
        SpringApplication.run(PubSubApplication.class, args);
    }
}
