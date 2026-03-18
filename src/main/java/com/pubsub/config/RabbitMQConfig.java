package com.pubsub.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RabbitMQ configuration with connection pooling, exchanges, DLQ, and JSON serialization.
 */
@Configuration
public class RabbitMQConfig {

    private final PubSubProperties properties;

    public RabbitMQConfig(PubSubProperties properties) {
        this.properties = properties;
    }

    // ───────────── Connection Factory with Pooling ─────────────

    @Bean
    public CachingConnectionFactory connectionFactory(
            @Value("${spring.rabbitmq.host:localhost}") String host,
            @Value("${spring.rabbitmq.port:5672}") int port,
            @Value("${spring.rabbitmq.username:guest}") String username,
            @Value("${spring.rabbitmq.password:guest}") String password) {

        CachingConnectionFactory factory = new CachingConnectionFactory(host, port);
        factory.setUsername(username);
        factory.setPassword(password);

        // Connection pooling: cache channels for performance
        factory.setCacheMode(CachingConnectionFactory.CacheMode.CHANNEL);
        factory.setChannelCacheSize(properties.getConnectionPool().getMaxTotal());
        factory.setChannelCheckoutTimeout(properties.getConnectionPool().getMaxWaitMs());

        // Heartbeat for connection health monitoring
        factory.setRequestedHeartBeat(properties.getHeartbeat().getIntervalSeconds());
        factory.setConnectionTimeout(properties.getHeartbeat().getTimeoutSeconds() * 1000);

        // Enable publisher confirms for at-least-once delivery
        factory.setPublisherConfirmType(CachingConnectionFactory.ConfirmType.CORRELATED);
        factory.setPublisherReturns(true);

        return factory;
    }

    // ───────────── Message Converter (JSON) ─────────────

    @Bean
    public MessageConverter jsonMessageConverter() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return new Jackson2JsonMessageConverter(mapper);
    }

    // ───────────── RabbitTemplate ─────────────

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         MessageConverter jsonMessageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter);
        template.setMandatory(true); // enable returns for unroutable messages
        template.setExchange(properties.getExchange().getName());
        return template;
    }

    // ───────────── RabbitAdmin for dynamic queue/exchange creation ─────────────

    @Bean
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory) {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        admin.setAutoStartup(true);
        return admin;
    }

    // ───────────── Listener Container Factory ─────────────

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter jsonMessageConverter) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(jsonMessageConverter);
        factory.setConcurrentConsumers(2);
        factory.setMaxConcurrentConsumers(10);
        factory.setPrefetchCount(10);
        factory.setDefaultRequeueRejected(false); // send to DLQ on rejection
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        return factory;
    }

    // ───────────── Main Topic Exchange ─────────────

    @Bean
    public TopicExchange topicExchange() {
        return ExchangeBuilder
                .topicExchange(properties.getExchange().getName())
                .durable(properties.getExchange().isDurable())
                .build();
    }

    // ───────────── Dead Letter Exchange & Queue ─────────────

    @Bean
    public DirectExchange deadLetterExchange() {
        return ExchangeBuilder
                .directExchange(properties.getDeadLetter().getExchangeName())
                .durable(true)
                .build();
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder
                .durable(properties.getDeadLetter().getQueueName())
                .build();
    }

    @Bean
    public Binding deadLetterBinding(Queue deadLetterQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder
                .bind(deadLetterQueue)
                .to(deadLetterExchange)
                .with(properties.getDeadLetter().getRoutingKey());
    }
}
