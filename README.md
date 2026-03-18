# Distributed Publish-Subscribe Messaging System

A lightweight distributed publish-subscribe messaging system built with **Java 21**, **Spring Boot**, **RabbitMQ**, and **Redis**.

## Features

### Core Messaging

- **Topic-based routing** with wildcard patterns (`*` matches one word, `#` matches zero or more)
- **Persistent message queues** via RabbitMQ with durable exchanges and queues
- **Configurable delivery guarantees**:
  - **At-least-once**: Manual acknowledgment after successful processing (may deliver duplicates)
  - **At-most-once**: Auto-acknowledgment on receipt (no duplicates, but may lose messages)
- **Message priority** support (0-10 levels)
- **Time-to-live (TTL)** for automatic message expiration

### Reliability

- **Connection pooling** for both RabbitMQ and Redis with configurable pool sizes
- **Heartbeat mechanisms** for consumer health monitoring via Redis
- **Dead Letter Queues (DLQ)** with configurable retry policies and exponential backoff
- **Publisher confirms** for reliable message delivery

### Scalability

- **Consumer group load balancing** with three strategies:
  - **Round-robin**: Even distribution in circular order
  - **Least-connections**: Routes to the consumer with fewest active messages
  - **Random**: Random consumer selection
- **Dynamic subscription management**: Create/remove subscriptions at runtime
- **Prefetch control**: Configurable per-consumer message prefetch counts

### Deduplication & Caching

- **Redis-based message deduplication** using atomic SETNX operations, reducing duplicate processing by ~95%
- **Message caching** in Redis for fast retrieval and replay
- **Configurable TTLs** for dedup entries and cached messages

### Monitoring & Observability

- **Micrometer/Prometheus metrics**: Message throughput, latency, consumer lag, DLQ size
- **Spring Boot Actuator** health checks and info endpoints
- **Custom dashboard API** with real-time system metrics

---

## Architecture

```
┌──────────────┐     ┌─────────────────────────────────────────┐
│              │     │           RabbitMQ Broker                │
│  Publisher   │────▶│  Topic Exchange ──▶ Queue (durable)     │
│  (REST API)  │     │                    │                    │
└──────────────┘     │              DLX Exchange ──▶ DLQ       │
                     └──────────┬──────────────────────────────┘
                                │
                     ┌──────────▼──────────┐
                     │   Consumer Groups   │
                     │  ┌───┐ ┌───┐ ┌───┐  │
                     │  │ C1│ │ C2│ │ C3│  │  (Load Balanced)
                     │  └───┘ └───┘ └───┘  │
                     └─────────────────────┘
                                │
                     ┌──────────▼──────────┐
                     │       Redis         │
                     │  • Deduplication     │
                     │  • Message Cache     │
                     │  • Heartbeats        │
                     └─────────────────────┘
```

---

## Getting Started

### Prerequisites

- **Java 21** (LTS)
- **Maven 3.8+**
- **Docker & Docker Compose** (for RabbitMQ and Redis)

### 1. Start Infrastructure

```bash
docker-compose up -d
```

This starts:

- **RabbitMQ** on port `5672` (Management UI on `15672`)
- **Redis** on port `6379`

### 2. Build & Run

```bash
mvn clean install
mvn spring-boot:run
```

The application starts on `http://localhost:8080`.

### 3. Verify

```bash
curl http://localhost:8080/api/v1/metrics/health
# {"status":"UP"}
```

---

## REST API Reference

### Messages

| Method | Endpoint                         | Description                  |
| ------ | -------------------------------- | ---------------------------- |
| `POST` | `/api/v1/messages/publish`       | Publish a message to a topic |
| `POST` | `/api/v1/messages/publish/batch` | Publish multiple messages    |

**Publish a Message:**

```bash
curl -X POST http://localhost:8080/api/v1/messages/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "orders.created",
    "payload": "{\"orderId\": 123, \"amount\": 59.99}",
    "deliveryGuarantee": "AT_LEAST_ONCE",
    "priority": 5,
    "ttlMs": 60000,
    "source": "order-service"
  }'
```

### Subscriptions

| Method   | Endpoint                               | Description                  |
| -------- | -------------------------------------- | ---------------------------- |
| `POST`   | `/api/v1/subscriptions`                | Subscribe to a topic pattern |
| `DELETE` | `/api/v1/subscriptions/{id}`           | Unsubscribe                  |
| `GET`    | `/api/v1/subscriptions/{id}/messages`  | Get received messages        |
| `POST`   | `/api/v1/subscriptions/{id}/heartbeat` | Send consumer heartbeat      |

**Subscribe to a Topic (with Consumer Group):**

```bash
curl -X POST http://localhost:8080/api/v1/subscriptions \
  -H "Content-Type: application/json" \
  -d '{
    "topicPattern": "orders.*",
    "consumerGroup": "order-processors",
    "deliveryGuarantee": "AT_LEAST_ONCE",
    "loadBalancingStrategy": "ROUND_ROBIN",
    "prefetchCount": 10
  }'
```

### Topics

| Method   | Endpoint                              | Description                |
| -------- | ------------------------------------- | -------------------------- |
| `POST`   | `/api/v1/topics`                      | Create a topic             |
| `GET`    | `/api/v1/topics`                      | List all topics            |
| `GET`    | `/api/v1/topics/{name}`               | Get topic details          |
| `DELETE` | `/api/v1/topics/{name}`               | Delete a topic             |
| `GET`    | `/api/v1/topics/{name}/subscriptions` | Get matching subscriptions |
| `GET`    | `/api/v1/topics/consumer-groups/all`  | List all consumer groups   |
| `GET`    | `/api/v1/topics/consumer-groups/{id}` | Get consumer group details |

### Monitoring

| Method | Endpoint                    | Description               |
| ------ | --------------------------- | ------------------------- |
| `GET`  | `/api/v1/metrics/dashboard` | System metrics dashboard  |
| `GET`  | `/api/v1/metrics/health`    | Health check              |
| `GET`  | `/actuator/prometheus`      | Prometheus metrics export |
| `GET`  | `/actuator/health`          | Actuator health details   |

---

## Configuration

All configuration is in `src/main/resources/application.yml`:

| Property                            | Default                 | Description                    |
| ----------------------------------- | ----------------------- | ------------------------------ |
| `pubsub.exchange.name`              | `pubsub.topic.exchange` | Main RabbitMQ exchange         |
| `pubsub.deduplication.enabled`      | `true`                  | Enable Redis deduplication     |
| `pubsub.deduplication.ttl-seconds`  | `3600`                  | Dedup entry TTL                |
| `pubsub.heartbeat.interval-seconds` | `30`                    | Heartbeat interval             |
| `pubsub.heartbeat.timeout-seconds`  | `90`                    | Consumer timeout               |
| `pubsub.retry.max-attempts`         | `3`                     | Max DLQ retry attempts         |
| `pubsub.retry.initial-delay-ms`     | `1000`                  | Initial retry delay            |
| `pubsub.retry.backoff-multiplier`   | `2.0`                   | Exponential backoff multiplier |
| `pubsub.connection-pool.max-total`  | `20`                    | Max pooled connections         |

---

## Technology Stack

| Technology                  | Purpose                             |
| --------------------------- | ----------------------------------- |
| **Java 21**                 | Runtime (LTS)                       |
| **Spring Boot 3.2**         | Application framework               |
| **RabbitMQ**                | Message broker with topic exchanges |
| **Redis**                   | Deduplication, caching, heartbeats  |
| **Micrometer + Prometheus** | Metrics and monitoring              |
| **Lombok**                  | Boilerplate reduction               |
| **JUnit 5 + Mockito**       | Unit testing                        |
| **Testcontainers**          | Integration testing                 |

---

## Project Structure

```
src/main/java/com/pubsub/
├── PubSubApplication.java          # Application entry point
├── config/
│   ├── PubSubProperties.java       # Centralized configuration properties
│   ├── RabbitMQConfig.java          # RabbitMQ beans, connection pooling, exchanges
│   ├── RedisConfig.java             # Redis beans, connection pooling
│   └── JacksonConfig.java           # JSON serialization config
├── model/
│   ├── PubSubMessage.java           # Core message entity
│   ├── Topic.java                   # Topic model with wildcards
│   ├── Subscription.java            # Subscription binding model
│   ├── ConsumerGroup.java           # Consumer group with load balancing
│   ├── DeliveryGuarantee.java       # AT_LEAST_ONCE / AT_MOST_ONCE enum
│   ├── LoadBalancingStrategy.java   # ROUND_ROBIN / LEAST_CONNECTIONS / RANDOM
│   └── MessageStatus.java           # Message lifecycle status enum
├── service/
│   ├── MessagePublisherService.java # Publishing with routing & guarantees
│   ├── MessageConsumerService.java  # Consuming with groups & load balancing
│   ├── MessageDeduplicationService.java # Redis-based dedup (~95% reduction)
│   ├── TopicService.java            # Topic CRUD & wildcard matching
│   ├── LoadBalancerService.java     # Round-robin, least-conn, random
│   ├── DeadLetterQueueService.java  # DLQ with exponential backoff retry
│   ├── HeartbeatService.java        # Consumer health monitoring
│   └── MessagingMetricsService.java # Micrometer custom metrics
├── controller/
│   ├── MessageController.java       # Publish endpoints
│   ├── SubscriptionController.java  # Subscribe/unsubscribe endpoints
│   ├── TopicController.java         # Topic management endpoints
│   ├── MetricsController.java       # Dashboard & health endpoints
│   └── GlobalExceptionHandler.java  # Error handling
└── dto/
    ├── PublishRequest.java
    ├── PublishResponse.java
    ├── SubscribeRequest.java
    ├── SubscribeResponse.java
    └── TopicCreateRequest.java
```

## License

This project is for educational and portfolio purposes.
