package com.pubsub.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pubsub.dto.PublishRequest;
import com.pubsub.dto.PublishResponse;
import com.pubsub.model.DeliveryGuarantee;
import com.pubsub.service.MessagePublisherService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(MessageController.class)
@DisplayName("Message Controller Tests")
class MessageControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private MessagePublisherService publisherService;

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    @DisplayName("Should publish message successfully")
    void shouldPublishMessage() throws Exception {
        PublishRequest request = PublishRequest.builder()
                .topic("orders.created")
                .payload("{\"orderId\": 123}")
                .deliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        PublishResponse response = PublishResponse.builder()
                .messageId("msg-001")
                .topic("orders.created")
                .status("PUBLISHED")
                .timestamp(Instant.now())
                .deduplicated(false)
                .build();

        when(publisherService.publish(any())).thenReturn(response);

        mockMvc.perform(post("/api/v1/messages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.messageId").value("msg-001"))
                .andExpect(jsonPath("$.topic").value("orders.created"))
                .andExpect(jsonPath("$.status").value("PUBLISHED"))
                .andExpect(jsonPath("$.deduplicated").value(false));
    }

    @Test
    @DisplayName("Should return 400 for missing topic")
    void shouldReturn400ForMissingTopic() throws Exception {
        PublishRequest request = PublishRequest.builder()
                .payload("test data")
                .build();

        mockMvc.perform(post("/api/v1/messages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }

    @Test
    @DisplayName("Should return 400 for missing payload")
    void shouldReturn400ForMissingPayload() throws Exception {
        PublishRequest request = PublishRequest.builder()
                .topic("orders.created")
                .build();

        mockMvc.perform(post("/api/v1/messages/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest());
    }
}
