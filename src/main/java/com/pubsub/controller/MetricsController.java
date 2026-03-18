package com.pubsub.controller;

import com.pubsub.service.DeadLetterQueueService;
import com.pubsub.service.HeartbeatService;
import com.pubsub.service.MessageConsumerService;
import com.pubsub.service.MessagingMetricsService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * REST controller for monitoring system health and metrics.
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/metrics")
public class MetricsController {

    private final MessagingMetricsService metricsService;
    private final MessageConsumerService consumerService;
    private final DeadLetterQueueService dlqService;
    private final HeartbeatService heartbeatService;

    public MetricsController(MessagingMetricsService metricsService,
                              MessageConsumerService consumerService,
                              DeadLetterQueueService dlqService,
                              HeartbeatService heartbeatService) {
        this.metricsService = metricsService;
        this.consumerService = consumerService;
        this.dlqService = dlqService;
        this.heartbeatService = heartbeatService;
    }

    /**
     * Get system dashboard metrics.
     *
     * GET /api/v1/metrics/dashboard
     */
    @GetMapping("/dashboard")
    public ResponseEntity<Map<String, Object>> getDashboard() {
        Map<String, Object> dashboard = new LinkedHashMap<>();

        // Message counters
        Map<String, Object> messages = new LinkedHashMap<>();
        messages.put("totalPublished", metricsService.getTotalPublished());
        messages.put("totalConsumed", metricsService.getTotalConsumed());
        messages.put("totalFailed", metricsService.getTotalFailed());
        messages.put("totalDuplicated", metricsService.getTotalDuplicated());
        messages.put("totalDeadLettered", metricsService.getTotalDeadLettered());
        dashboard.put("messages", messages);

        // Consumer info
        Map<String, Object> consumers = new LinkedHashMap<>();
        consumers.put("activeListeners", consumerService.getActiveListenerCount());
        consumers.put("activeConsumers", metricsService.getActiveConsumerCount());
        consumers.put("aliveConsumers", heartbeatService.getAliveConsumerCount());
        dashboard.put("consumers", consumers);

        // DLQ info
        Map<String, Object> dlq = new LinkedHashMap<>();
        dlq.put("queueSize", dlqService.getDeadLetterQueueSize());
        dashboard.put("deadLetterQueue", dlq);

        return ResponseEntity.ok(dashboard);
    }

    /**
     * Simple health check endpoint.
     *
     * GET /api/v1/metrics/health
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "UP"));
    }
}
