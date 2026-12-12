# E-commerce Backend System

[日本語](README.ja.md) · **English** · [한국어](README.ko.md)

A backend for an e-commerce service covering product browsing, likes, orders, payments, coupons, a waiting queue, and ranking aggregation.
Rather than plain CRUD, it focuses on problems that commonly break commerce systems — **concurrency, idempotency, external payment failures, duplicate event handling, and delayed ranking updates** — and verifies each one with tests.

| | |
|---|---|
| Author | Seokhyun Park · [GitHub @SooChe](https://github.com/SooChe) |
| Period | 2026-05-09 ~ 2026-07-18 |
| Details | [PORTFOLIO.ko.md](PORTFOLIO.ko.md) (Korean) · [PDF (Korean)](docs/portfolio/portfolio.ko.pdf) · [PDF (Japanese)](docs/portfolio/portfolio.ja.pdf) |

## Highlights

- **Order/payment consistency**: reserve stock → `PENDING` → `PAID`/`FAILED` depending on the PG result; stock is restored on failure; Circuit Breaker applied
- **Concurrency control**: pessimistic locks prevent stock/coupon races; 1,000 concurrent requests for 100 coupons issue exactly 100
- **Event pipeline**: Outbox → Kafka → product metrics/ranking, duplicate-consumption protection via `eventId`, version guard via `occurredAt`
- **Redis**: Sorted Set waiting queue (`ZADD NX` / `ZRANK` / `ZPOPMIN`), daily ranking, product cache
- **Spring Batch**: weekly/monthly ranking built from daily metric snapshots; re-runs never create duplicates

## Tech Stack

| Area | Technology |
|---|---|
| Language / Framework | Java 21, Spring Boot 3.4.4, Spring MVC, Spring Batch, Spring Security |
| Persistence | MySQL 8.0, Spring Data JPA |
| Cache / Queue | Redis 7.0 |
| Messaging | Kafka 3.5.1, Spring Kafka, Outbox Pattern |
| Reliability | Resilience4j Circuit Breaker, scheduler-based compensation |
| Test | JUnit 5, AssertJ, Mockito, Testcontainers, EmbeddedKafka, Awaitility |
| Build / Infra | Gradle, Docker Compose, Multi Module |

## Architecture

```mermaid
flowchart LR
    Client[Client] --> API[commerce-api]
    API --> MySQL[(MySQL)]
    API --> Redis[(Redis)]
    API --> PG[pg-simulator]
    API --> Outbox[(Outbox Table)]
    Outbox --> Relay[Outbox Relay]
    Relay --> Kafka[(Kafka)]
    Kafka --> Metrics[Metrics Consumer]
    Metrics --> MySQL
    Metrics --> Ranking[Ranking Event]
    Ranking --> Redis
    Batch[commerce-batch] --> MySQL
    Streamer[commerce-streamer] --> Kafka
```

### Modules

| Module | Role |
|---|---|
| `apps:commerce-api` | APIs for products, brands, likes, orders, payments, coupons, waiting queue |
| `apps:commerce-batch` | Daily/weekly/monthly product metric snapshots and ranking aggregation |
| `apps:commerce-streamer` | Module extending the Kafka event consumption flow |
| `apps:pg-simulator` | PG simulator standing in for an external payment system |
| `modules:jpa` `redis` `kafka` | Shared infrastructure modules |
| `supports:*` | Shared Jackson and logging configuration |

### Design Principles

- The domain depends on nothing; interfaces such as Repository and PaymentGateway are owned by the domain (DIP).
- Packages are split into `domain` / `application` / `infrastructure`, and domain purity is verified by tests.
- Fake Repository / Fake PaymentGateway let domain rules be tested first, without external dependencies.

## Features

| Feature | Details |
|---|---|
| Products/Brands | Status management (DRAFT/ACTIVE/DELETED), role-based visibility, sorting (latest/price/likes), Redis cache |
| Likes | Idempotent under repeated requests; domain events on change |
| Orders/Payments | Stock locking, coupon usage, compensation on PG failure/timeout, scheduler re-checks `PENDING` orders |
| First-come coupons | Pessimistic lock + `requestId` result storage prevent over- and duplicate issuance |
| Waiting queue | Redis Sorted Set, Entry Token with TTL |
| Metrics/Ranking | Outbox + Kafka, idempotent consumption, Redis daily ranking, Batch weekly/monthly ranking |

## Testing

About 280 Java sources and 64 test files, verifying domain, service, infrastructure, batch, and event-pipeline layers.

- Concurrent orders for one product decrement stock exactly
- One coupon used by concurrent orders is consumed only once
- Concurrent likes on one product are counted exactly
- 1,000 concurrent requests for 100 coupons issue only 100
- Duplicate Kafka events are not applied twice to metrics/ranking
- Re-running a batch never duplicates rankings for the same period
- Circuit Breaker Open/Half-Open transition boundaries

## Getting Started

Prerequisites: JDK 21, Docker

```bash
# Start infrastructure (MySQL, Redis, Kafka)
docker compose -f docker/infra-compose.yml up -d

# Run all tests
./gradlew test

# Run the API server
./gradlew :apps:commerce-api:bootRun
```

For monitoring (Grafana etc.), use `docker/monitoring-compose.yml`.

## Documents

- [PORTFOLIO.ko.md](PORTFOLIO.ko.md): detailed document (Korean) with sequence/class diagrams, problem-solving cases, and future improvements
