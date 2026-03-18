package com.pubsub.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Central configuration properties for the pub-sub messaging system.
 * Binds to 'pubsub.*' properties in application.yml.
 */
@Data
@Configuration
@ConfigurationProperties(prefix = "pubsub")
public class PubSubProperties {

    /** RabbitMQ exchange configuration. */
    private Exchange exchange = new Exchange();

    /** Dead letter queue configuration. */
    private DeadLetter deadLetter = new DeadLetter();

    /** Redis deduplication configuration. */
    private Deduplication deduplication = new Deduplication();

    /** Heartbeat configuration. */
    private Heartbeat heartbeat = new Heartbeat();

    /** Connection pool configuration. */
    private ConnectionPool connectionPool = new ConnectionPool();

    /** Retry policy configuration. */
    private Retry retry = new Retry();

    @Data
    public static class Exchange {
        /** Name of the main topic exchange. */
        private String name = "pubsub.topic.exchange";
        /** Exchange type (topic, direct, fanout). */
        private String type = "topic";
        /** Whether the exchange is durable. */
        private boolean durable = true;
        /** Whether to auto-delete when unused. */
        private boolean autoDelete = false;
    }

    @Data
    public static class DeadLetter {
        /** Dead letter exchange name. */
        private String exchangeName = "pubsub.dlx.exchange";
        /** Dead letter queue name. */
        private String queueName = "pubsub.dlq";
        /** Routing key for dead-lettered messages. */
        private String routingKey = "dead-letter";
        /** Whether DLQ is enabled. */
        private boolean enabled = true;
        /** Time before retrying dead-lettered messages (ms). */
        private long retryDelayMs = 5000;
    }

    @Data
    public static class Deduplication {
        /** Whether deduplication is enabled. */
        private boolean enabled = true;
        /** TTL for dedup keys in Redis (seconds). */
        private long ttlSeconds = 3600;
        /** Redis key prefix for dedup entries. */
        private String keyPrefix = "pubsub:dedup:";
        /** Redis key prefix for message cache. */
        private String cachePrefix = "pubsub:cache:";
        /** TTL for cached messages (seconds). */
        private long cacheTtlSeconds = 1800;
    }

    @Data
    public static class Heartbeat {
        /** Whether heartbeat monitoring is enabled. */
        private boolean enabled = true;
        /** Heartbeat interval in seconds. */
        private int intervalSeconds = 30;
        /** Timeout before a consumer is considered dead (seconds). */
        private int timeoutSeconds = 90;
        /** Redis key prefix for heartbeat entries. */
        private String keyPrefix = "pubsub:heartbeat:";
    }

    @Data
    public static class ConnectionPool {
        /** Minimum number of idle connections. */
        private int minIdle = 2;
        /** Maximum number of idle connections. */
        private int maxIdle = 10;
        /** Maximum total connections. */
        private int maxTotal = 20;
        /** Maximum wait time for a connection from the pool (ms). */
        private long maxWaitMs = 5000;
        /** Whether to test connections on borrow. */
        private boolean testOnBorrow = true;
    }

    @Data
    public static class Retry {
        /** Maximum number of retry attempts. */
        private int maxAttempts = 3;
        /** Initial delay before first retry (ms). */
        private long initialDelayMs = 1000;
        /** Multiplier for exponential backoff. */
        private double backoffMultiplier = 2.0;
        /** Maximum delay between retries (ms). */
        private long maxDelayMs = 30000;
    }
}
