package com.pubsub.service;

import com.pubsub.config.PubSubProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Heartbeat mechanism for monitoring consumer health.
 *
 * Each active consumer sends periodic heartbeats stored in Redis.
 * A scheduled checker detects consumers that have missed their heartbeat
 * window and marks them as dead, triggering cleanup and rebalancing.
 */
@Slf4j
@Service
public class HeartbeatService {

    private final StringRedisTemplate redisTemplate;
    private final PubSubProperties properties;
    private final MessagingMetricsService metricsService;

    /** Local tracking of registered consumer IDs. */
    private final Map<String, Instant> registeredConsumers = new ConcurrentHashMap<>();

    /** Listeners notified when a consumer is detected as dead. */
    private final Map<String, Runnable> deathCallbacks = new ConcurrentHashMap<>();

    public HeartbeatService(StringRedisTemplate redisTemplate,
                             PubSubProperties properties,
                             MessagingMetricsService metricsService) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.metricsService = metricsService;
    }

    /**
     * Register a consumer for heartbeat monitoring.
     */
    public void registerConsumer(String consumerId) {
        registeredConsumers.put(consumerId, Instant.now());
        sendHeartbeat(consumerId);
        log.info("Registered consumer for heartbeat monitoring: {}", consumerId);
    }

    /**
     * Deregister a consumer from heartbeat monitoring.
     */
    public void deregisterConsumer(String consumerId) {
        registeredConsumers.remove(consumerId);
        deathCallbacks.remove(consumerId);
        String key = properties.getHeartbeat().getKeyPrefix() + consumerId;
        redisTemplate.delete(key);
        log.info("Deregistered consumer from heartbeat monitoring: {}", consumerId);
    }

    /**
     * Register a callback to be invoked when a consumer is detected as dead.
     */
    public void onConsumerDeath(String consumerId, Runnable callback) {
        deathCallbacks.put(consumerId, callback);
    }

    /**
     * Send a heartbeat for a consumer. Stores the current timestamp in Redis
     * with a TTL equal to the timeout period.
     */
    public void sendHeartbeat(String consumerId) {
        if (!properties.getHeartbeat().isEnabled()) return;

        String key = properties.getHeartbeat().getKeyPrefix() + consumerId;
        int timeout = properties.getHeartbeat().getTimeoutSeconds();

        redisTemplate.opsForValue().set(key, Instant.now().toString(),
                Duration.ofSeconds(timeout));

        registeredConsumers.put(consumerId, Instant.now());
        log.trace("Heartbeat sent for consumer: {}", consumerId);
    }

    /**
     * Check if a consumer is alive (has a valid heartbeat in Redis).
     */
    public boolean isAlive(String consumerId) {
        String key = properties.getHeartbeat().getKeyPrefix() + consumerId;
        return Boolean.TRUE.equals(redisTemplate.hasKey(key));
    }

    /**
     * Scheduled task that checks all registered consumers for missed heartbeats.
     * Runs at the configured heartbeat interval.
     */
    @Scheduled(fixedDelayString = "${pubsub.heartbeat.interval-seconds:30}000")
    public void checkHeartbeats() {
        if (!properties.getHeartbeat().isEnabled()) return;

        log.debug("Checking heartbeats for {} registered consumers", registeredConsumers.size());

        for (String consumerId : registeredConsumers.keySet()) {
            if (!isAlive(consumerId)) {
                log.warn("Consumer '{}' missed heartbeat — marking as dead", consumerId);
                handleDeadConsumer(consumerId);
            }
        }
    }

    /**
     * Handle a consumer that has been detected as dead.
     */
    private void handleDeadConsumer(String consumerId) {
        registeredConsumers.remove(consumerId);
        metricsService.decrementActiveConsumers();

        // Invoke death callback if registered
        Runnable callback = deathCallbacks.remove(consumerId);
        if (callback != null) {
            try {
                callback.run();
            } catch (Exception e) {
                log.error("Error in death callback for consumer '{}': {}", consumerId, e.getMessage());
            }
        }

        log.info("Dead consumer '{}' cleaned up", consumerId);
    }

    /**
     * Send heartbeats for all locally registered consumers.
     * Called periodically by the scheduler.
     */
    @Scheduled(fixedDelayString = "${pubsub.heartbeat.interval-seconds:30}000",
               initialDelayString = "${pubsub.heartbeat.interval-seconds:30}000")
    public void sendAllHeartbeats() {
        if (!properties.getHeartbeat().isEnabled()) return;

        for (String consumerId : registeredConsumers.keySet()) {
            sendHeartbeat(consumerId);
        }
    }

    /**
     * Get the set of all currently registered consumer IDs.
     */
    public Set<String> getRegisteredConsumers() {
        return registeredConsumers.keySet();
    }

    /**
     * Get the count of alive consumers.
     */
    public long getAliveConsumerCount() {
        return registeredConsumers.keySet().stream()
                .filter(this::isAlive)
                .count();
    }
}
