# 이커머스 백엔드 시스템

[日本語](README.ja.md) · [English](README.en.md) · **한국어**

상품 탐색부터 좋아요, 주문, 결제, 쿠폰, 대기열, 랭킹 집계까지 이어지는 이커머스 백엔드입니다.
단순 CRUD보다 커머스에서 자주 터지는 **동시성 · 멱등성 · 외부 결제 실패 · 이벤트 중복 처리 · 랭킹 지연 반영** 문제를 테스트로 검증하며 구현했습니다.

| | |
|---|---|
| 작성자 | 박석현 · [GitHub @SooChe](https://github.com/SooChe) |
| 기간 | 2026.05.09 ~ 2026.07.18 |
| 상세 문서 | [PORTFOLIO.ko.md](PORTFOLIO.ko.md) · [PDF (한국어)](docs/portfolio/portfolio.ko.pdf) · [PDF (日本語)](docs/portfolio/portfolio.ja.pdf) |

## 핵심 포인트

- **주문/결제 정합성**: 재고 선점 → `PENDING` → PG 결과에 따라 `PAID`/`FAILED`, 실패 시 재고 복구, Circuit Breaker 적용
- **동시성 제어**: 비관적 락으로 재고·쿠폰 경합 방지, 100장 쿠폰에 1000명 동시 요청 시 정확히 100장 발급 검증
- **이벤트 파이프라인**: Outbox → Kafka → 상품 지표/랭킹, `eventId` 기반 중복 소비 방지, `occurredAt` version guard
- **Redis 활용**: Sorted Set 대기열(`ZADD NX`/`ZRANK`/`ZPOPMIN`), 일간 랭킹, 상품 캐시
- **Spring Batch**: 일간 지표 스냅샷 기반 주간/월간 랭킹 집계, 재실행에도 중복 생성 없음

## 기술 스택

| 구분 | 기술 |
|---|---|
| Language / Framework | Java 21, Spring Boot 3.4.4, Spring MVC, Spring Batch, Spring Security |
| Persistence | MySQL 8.0, Spring Data JPA |
| Cache / Queue | Redis 7.0 |
| Messaging | Kafka 3.5.1, Spring Kafka, Outbox Pattern |
| Reliability | Resilience4j Circuit Breaker, Scheduler 기반 보상 처리 |
| Test | JUnit 5, AssertJ, Mockito, Testcontainers, EmbeddedKafka, Awaitility |
| Build / Infra | Gradle, Docker Compose, Multi Module |

## 아키텍처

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

### 모듈 구성

| 모듈 | 역할 |
|---|---|
| `apps:commerce-api` | 상품, 브랜드, 좋아요, 주문, 결제, 쿠폰, 대기열 API |
| `apps:commerce-batch` | 일/주/월 단위 상품 지표 스냅샷 및 랭킹 집계 |
| `apps:commerce-streamer` | Kafka 이벤트 소비 흐름 확장 모듈 |
| `apps:pg-simulator` | 외부 결제 시스템을 가정한 PG 시뮬레이터 |
| `modules:jpa` `redis` `kafka` | 공통 인프라 모듈 |
| `supports:*` | Jackson, Logging 공통 설정 |

### 설계 원칙

- 도메인은 어떤 것에도 의존하지 않으며, Repository·PaymentGateway 같은 인터페이스의 소유권은 도메인에 있습니다 (DIP).
- 패키지는 `domain` / `application` / `infrastructure` 로 분리했고, 도메인 순수성은 테스트로 검증합니다.
- 테스트는 Fake Repository / Fake PaymentGateway 로 외부 의존 없이 도메인 규칙을 먼저 검증합니다.

## 주요 기능

| 기능 | 내용 |
|---|---|
| 상품/브랜드 | 상태 관리(DRAFT/ACTIVE/DELETED), 권한별 조회 범위, 정렬(최신/가격/좋아요), Redis 캐시 |
| 좋아요 | 중복 요청에도 멱등, 변경 시 도메인 이벤트 발행 |
| 주문/결제 | 재고 락, 쿠폰 사용, PG 실패·타임아웃 보상, `PENDING` 주문 스케줄러 재확인 |
| 선착순 쿠폰 | 비관적 락 + `requestId` 기반 결과 저장으로 초과·중복 발급 방지 |
| 대기열 | Redis Sorted Set, TTL이 있는 Entry Token 발급 |
| 지표/랭킹 | Outbox + Kafka, 멱등 소비, Redis 일간 랭킹, Batch 주간/월간 랭킹 |

## 테스트

Java 소스 약 280개, 테스트 파일 64개. 도메인 · 서비스 · 인프라 · 배치 · 이벤트 파이프라인을 계층별로 검증합니다.

- 동일 상품 동시 주문 시 재고 정확히 차감
- 같은 쿠폰으로 동시 주문해도 한 번만 사용
- 동시 좋아요 요청 시 좋아요 수 정확히 반영
- 쿠폰 100장에 1000명 동시 요청 시 100장만 발급
- Kafka 중복 이벤트가 지표/랭킹에 중복 반영되지 않음
- Batch 재실행 시 동일 기간 랭킹 중복 생성 없음
- Circuit Breaker Open/Half-Open 전환 경계값

## 실행 방법

사전 준비: JDK 21, Docker

```bash
# 인프라 실행 (MySQL, Redis, Kafka)
docker compose -f docker/infra-compose.yml up -d

# 전체 테스트
./gradlew test

# API 서버 실행
./gradlew :apps:commerce-api:bootRun
```

모니터링(Grafana 등)은 `docker/monitoring-compose.yml` 을 사용합니다.

## 문서

- [PORTFOLIO.ko.md](PORTFOLIO.ko.md): 시퀀스/클래스 다이어그램, 문제 해결 사례, 향후 개선 계획 포함 상세 문서
