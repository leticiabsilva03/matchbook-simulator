# Matchbook Simulator

Backend system that simulates the complete lifecycle of trade orders in financial markets: from order capture to settlement confirmation.

The system processes orders through four independent microservices communicating exclusively via Apache Kafka, ensuring full traceability, resilience to partial failures, and consistent state across distributed components.

---

## Overview

When a trade order is submitted, it travels through a pipeline of independent services before reaching settlement:

```
[ORDER PLACED]
    └─► Validation  (business rules, balance check)
            └─► Execution   (routed to exchange, partial fills, timeouts)
                    └─► Settlement  (final record, counterparty, T+2)
```

Each stage is decoupled. Services communicate through Kafka events: no direct calls, no shared databases. A failure at any stage does not corrupt the state of the order; messages are retried and, after exhausting attempts, redirected to a dead letter topic for inspection.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                         KAFKA BROKER                             │
│                                                                  │
│   orders.placed ──► orders.validated ──► orders.executed         │
│                  └─► orders.rejected    └─► orders.settled       │
│                                         └─► orders.dlq           │
└──────────────────────────────────────────────────────────────────┘
        ▲                ▲                ▲                ▲
        │                │                │                │
┌───────┴──────┐ ┌───────┴──────┐ ┌───────┴──────┐ ┌──────┴───────┐
│    ORDER     │ │  VALIDATION  │ │  EXECUTION   │ │  SETTLEMENT  │
│   SERVICE    │ │   SERVICE    │ │   SERVICE    │ │   SERVICE    │
│   :8081      │ │   :8082      │ │   :8083      │ │   :8084      │
└───────┬──────┘ └───────┬──────┘ └───────┬──────┘ └──────┬───────┘
        │                │                │                │
      [DB]             [DB]             [DB]             [DB]
   PostgreSQL        PostgreSQL       PostgreSQL       PostgreSQL
```

Each service owns its database. All communication happens through events.

### Services

| Service | Port | Responsibility |
|---|---|---|
| `order-service` | 8081 | REST entry point. Receives, persists and publishes orders |
| `validation-service` | 8082 | Applies business rules. Routes to validated or rejected |
| `execution-service` | 8083 | Simulates exchange routing. Handles partial fills and timeouts |
| `settlement-service` | 8084 | Records final settlement with counterparty and T+2 date |

### Kafka Topics

| Topic | Producer | Consumer |
|---|---|---|
| `orders.placed` | order-service | validation-service |
| `orders.validated` | validation-service | execution-service |
| `orders.rejected` | validation-service | *(audit log)* |
| `orders.executed` | execution-service | settlement-service |
| `orders.settled` | settlement-service | *(audit log)* |
| `orders.dlq` | Spring Kafka (after retries) | *(monitoring)* |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Java 25 |
| Framework | Spring Boot 3 |
| Messaging | Apache Kafka (KRaft mode) |
| Database | PostgreSQL (AWS RDS in production) |
| Containerization | Docker + Docker Compose |
| Image Registry | AWS ECR |
| Hosting | AWS EC2 |
| Logs | AWS CloudWatch |
| Build | Maven |
| Tests | JUnit 5 + Testcontainers |
| API Docs | Springdoc OpenAPI (Swagger) |
| Observability | Spring Actuator + MDC |

---

## Running Locally

**Prerequisites:** Docker and Docker Compose installed.

```bash
git clone https://github.com/leticiabsilva03/matchbook-simulator
cd matchbook-simulator
docker-compose up
```

The system will be available at:
- Swagger UI: `http://localhost:8081/swagger-ui.html`
- Order Service: `http://localhost:8081`

**Submitting an order:**

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "asset": "PETR4",
    "side": "BUY",
    "quantity": 100,
    "price": 38.50,
    "type": "LIMIT",
    "brokerId": "broker-001"
  }'
```

**Checking order timeline:**

```bash
curl http://localhost:8081/api/orders/{orderId}/timeline
```

---

## Resilience Patterns

**Idempotent consumers**: Before processing any message, each consumer checks if the `orderId` already exists in its database. Duplicate messages (retries, restarts) are discarded safely.

**Retry with exponential backoff**: Failed messages are retried 3 times before being sent to `orders.dlq`. No message is silently lost.

**Dead Letter Topic**: `orders.dlq` holds messages that failed all retry attempts. They can be inspected and reprocessed manually without data loss.

**Known limitation**: The current design has a dual write risk: if the service persists to the database but crashes before publishing to Kafka, the order state becomes inconsistent. The solution is the Outbox Pattern (planned for a future iteration).

---

## Design Decisions

**Kafka over RabbitMQ**: Financial systems require message replay, horizontal scaling via partitions, and immutable audit logs. RabbitMQ discards messages after consumption, which is incompatible with order traceability requirements.

**KRaft over Zookeeper**: Kafka 3.x+ supports KRaft mode natively. Zookeeper is a legacy dependency that adds operational complexity without benefit in new deployments.

**Database per service**: Services are truly independent only when they own their data. Shared databases create hidden coupling: a schema change in one service breaks another. All cross-service data flow goes through Kafka events.

**Testcontainers over mocks**: Mocking Kafka or PostgreSQL tests the implementation, not the integration. Testcontainers spins up real instances during tests, which means a passing test is a real guarantee.

---

## Project Structure

```
Matchbook-simulator/
├── docker-compose.yml
├── README.md
├── order-service/
│   ├── src/
│   ├── Dockerfile
│   └── pom.xml
├── validation-service/
├── execution-service/
└── settlement-service/
```

Each service follows the same internal package structure:

```
com.Matchbook.{service}/
├── controller/     # order-service only
├── domain/         # JPA entities and enums
├── dto/            # Kafka events and REST request/response
├── messaging/      # Kafka producers and consumers
├── repository/     # JPA repositories
├── service/        # Business logic
└── config/         # Kafka and infrastructure configuration
```
