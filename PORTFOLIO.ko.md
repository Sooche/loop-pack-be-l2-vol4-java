# 이직 포트폴리오: 이커머스 백엔드 시스템

> 작성자: 박석현  
> 프로젝트 기간: 2026년 5월 9일 ~ 2026년 7월 18일  
> GitHub: [loop-pack-be-l2-vol4-java](https://github.com/SooChe/loop-pack-be-l2-vol4-java/tree/volume-10)

## 1. 프로젝트 요약

이커머스 서비스를 가정하고, 상품 탐색부터 좋아요, 주문, 결제, 쿠폰, 대기열, 랭킹 집계까지 확장 가능한 백엔드 흐름을 설계하고 구현했습니다. 단순 CRUD보다 커머스 도메인에서 자주 발생하는 **동시성**, **멱등성**, **외부 결제 실패**, **이벤트 중복 처리**, **랭킹 집계 지연 반영** 문제를 중심으로 구현했습니다.

핵심 목표는 세 가지였습니다.

- 주문/쿠폰/좋아요처럼 정합성이 중요한 기능에서 동시 요청에도 데이터가 깨지지 않도록 설계
- Kafka, Outbox, Redis, Batch를 활용해 사용자 행동 데이터를 상품 지표와 랭킹으로 확장
- 테스트를 먼저 작성하고 경계 조건을 검증하면서 기능을 점진적으로 완성

## 2. 기술 스택

| 구분 | 사용 기술 |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.4.4, Spring MVC, Spring Batch, Spring Security |
| Persistence | MySQL 8.0, Spring Data JPA |
| Cache / Queue | Redis 7.0, Redis Cache, Redis Sorted Set |
| Messaging | Kafka 3.5.1, Spring Kafka, Outbox Pattern |
| Reliability | Resilience4j Circuit Breaker, Scheduler 기반 보상 처리 |
| Test | JUnit 5, AssertJ, Mockito, Testcontainers, EmbeddedKafka, Awaitility |
| Build / Infra | Gradle, Docker Compose, Multi Module |

## 3. 시스템 구성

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

멀티모듈 구조로 API, Batch, Streamer, PG Simulator, 공통 인프라 모듈을 분리했습니다.

- `apps:commerce-api`: 상품, 브랜드, 좋아요, 주문, 결제, 쿠폰, 대기열 API
- `apps:commerce-batch`: 일/주/월 단위 상품 지표 스냅샷 및 랭킹 집계
- `apps:commerce-streamer`: Kafka 이벤트 소비 흐름 확장 모듈
- `apps:pg-simulator`: 외부 결제 시스템을 가정한 PG 시뮬레이터
- `modules:jpa`, `modules:redis`, `modules:kafka`: 공통 인프라 모듈
- `supports:*`: Jackson, Logging 공통 설정

### 3.1 주문/결제 시퀀스 다이어그램

```mermaid
sequenceDiagram
    actor U as 사용자
    participant C as OrderV1Controller
    participant OS as OrderService
    participant PR as ProductRepository
    participant CR as CouponRepository
    participant OR as OrderRepository
    participant PG as PaymentGateway

    U->>C: POST /api/v1/orders
    C->>OS: createOrder(userId, items, couponId)

    OS->>PR: findByIdWithLock(productId)
    PR-->>OS: Product

    opt 쿠폰 사용
        OS->>CR: findById / findByIdWithLock
        CR-->>OS: Coupon / UserCoupon
        OS->>OS: 소유자, 만료, 사용 가능 여부 검증
    end

    OS->>OS: 재고 전량 확인
    alt 재고 부족
        OS-->>C: 주문 실패
        C-->>U: 재고 부족 응답
    else 주문 가능
        OS->>PR: decreaseStock(items)
        OS->>OR: save(Order: PENDING, OrderItem Snapshot)
        OS->>PG: requestPayment(orderId, amount)

        alt PG SUCCESS
            PG-->>OS: SUCCESS
            OS->>OR: markPaid()
            OS->>OS: OrderCompletedEvent 발행
            OS-->>C: PAID
            C-->>U: 결제 완료
        else PG FAIL / TIMEOUT
            PG-->>OS: FAIL / TIMEOUT
            OS->>PR: restoreStock(items)
            OS->>OR: markFailed()
            OS-->>C: FAILED
            C-->>U: 결제 실패
        else Circuit Breaker OPEN
            PG-->>OS: CIRCUIT_OPEN
            OS--x C: PaymentUnavailableException
            C-->>U: 잠시 후 재시도 안내
        end
    end
```

### 3.2 핵심 도메인 클래스 다이어그램

```mermaid
classDiagram
    class Brand {
        +Long id
        +String name
        +Long ownerId
        +publish()
        +softDelete()
    }

    class Product {
        +Long id
        +Long brandId
        +String name
        +int price
        +int stock
        +long likeCount
        +boolean hasEnoughStock(int quantity)
        +decreaseStock(int quantity)
        +restoreStock(int quantity)
        +publish()
        +softDelete()
    }

    class Like {
        +Long id
        +Long userId
        +Long productId
    }

    class Order {
        +Long id
        +Long userId
        +String status
        +int totalAmount
        +addItem(OrderItem item)
        +applyDiscount(int originalAmount, int discountAmount)
        +markPaid()
        +markFailed()
    }

    class OrderItem {
        +Long id
        +Long productId
        +String productNameSnapshot
        +int priceSnapshot
        +int quantity
        +lineAmount()
    }

    class Coupon {
        +Long id
        +CouponType type
        +int discountValue
        +int maxCount
        +int issuedCount
        +issue()
        +discount(int amount)
        +isExpired()
    }

    class UserCoupon {
        +Long id
        +Long userId
        +Long couponId
        +String status
        +use()
        +isAvailable()
    }

    class PaymentGateway {
        <<interface>>
        +requestPayment(Long orderId, int amount) String
    }

    Brand "1" --> "N" Product : owns
    Product "1" --> "N" Like : receives
    Order "1" *-- "N" OrderItem : contains
    Coupon "1" --> "N" UserCoupon : issued as
    Order ..> PaymentGateway : requests payment
    OrderItem ..> Product : snapshot source
```

## 4. 주요 구현 기능

### 4.1 상품/브랜드 도메인

- 상품 생성, 수정, 삭제, 공개 상태 관리
- 브랜드 소유자와 운영자 권한에 따른 조회 가능 범위 분리
- 상품 목록 조회 시 브랜드 필터와 최신순/가격순/좋아요순 정렬 지원
- Redis Cache를 적용하고 상품 변경/좋아요 변경 시 캐시 무효화

### 4.2 좋아요 멱등 처리

좋아요는 사용자가 버튼을 여러 번 누르거나 네트워크 재시도로 같은 요청이 반복될 수 있으므로 멱등하게 처리했습니다.

- 이미 좋아요한 상품이면 저장과 이벤트 발행을 모두 생략
- 좋아요 취소 역시 기존 좋아요가 없으면 상태 변화 없이 종료
- 좋아요/취소 이벤트는 상품 지표와 랭킹 반영을 위해 도메인 이벤트로 발행

관련 구현:

- `LikeService.addLike`
- `ProductLikedEvent`, `ProductUnlikedEvent`
- `OutboxAppender`

### 4.3 주문/결제 정합성

주문 생성 흐름에서는 상품 재고, 쿠폰 사용, 결제 요청이 함께 얽히기 때문에 실패 지점별 보상 전략을 분리했습니다.

- 주문 전 상품 존재 여부와 공개 상태 검증
- 상품 조회 시 락을 사용해 동시 주문 시 재고 경합 방지
- 주문 항목 중 하나라도 재고가 부족하면 전체 주문 실패
- 결제 성공 시 주문 상태를 `PAID`로 변경
- 결제 실패/타임아웃 시 재고 복구 후 주문 상태를 `FAILED`로 변경
- Circuit Breaker가 열린 경우 예외를 발생시켜 트랜잭션 롤백 유도
- `PENDING` 주문은 스케줄러가 재확인하여 미확정 결제 상태를 후속 처리

관련 구현:

- `OrderService.createOrder`
- `PgPaymentGateway`
- `PaymentScheduler`
- `PgCircuitBreakerBoundaryTest`

### 4.4 선착순 쿠폰 발급

선착순 쿠폰 발급은 대표적인 동시성 문제로 보고, 발급 한도와 사용자 중복 발급을 함께 검증했습니다.

- `requestId` 기반으로 쿠폰 발급 요청 결과를 저장해 중복 처리 방지
- 쿠폰 조회 시 비관적 락을 적용해 발급 수량 초과 방지
- 이미 완료된 요청은 재처리하지 않음
- 100장 쿠폰에 1000명이 동시에 요청해도 정확히 100장만 발급되는 테스트 작성

관련 구현:

- `CouponIssueService.issue`
- `CouponConcurrencyTest.first_come_first_served_limit`

### 4.5 Redis 기반 대기열

트래픽이 몰리는 상황에서 사용자를 한 번에 입장시키지 않고, Redis Sorted Set을 사용해 대기열을 구성했습니다.

- `ZADD NX`로 중복 진입 시 최초 순번 유지
- `ZRANK`로 현재 순번 조회
- `ZPOPMIN`으로 일정 인원만 입장 처리
- 입장 가능 사용자는 TTL이 있는 Entry Token을 발급받아 API 진입

관련 구현:

- `WaitingQueueService`
- `WaitingQueueRedisRepository`
- `QueueScheduler`
- `EntryTokenService`

### 4.6 이벤트 기반 상품 지표/랭킹

좋아요, 좋아요 취소, 주문 완료 이벤트를 `CatalogEvent`로 변환해 Kafka로 발행하고, 소비 측에서 상품 지표와 랭킹을 반영했습니다.

- Outbox 테이블에 이벤트를 먼저 저장하고 별도 Relay가 Kafka 발행
- Kafka 발행 성공 후 Outbox 상태를 `SENT`로 변경
- 발행 실패 시 `INIT` 상태를 유지해 다음 주기 재시도
- `eventId`를 저장해 동일 이벤트 재수신 시 중복 반영 방지
- `occurredAt` 기반으로 오래된 이벤트를 무시하는 version guard 적용
- Redis ZSET에 일간 랭킹 점수 반영

관련 구현:

- `OutboxAppender`
- `OutboxRelay`
- `CatalogEventConsumer`
- `MetricsService.apply`
- `RankingScoreListener`
- `RankingRedisRepository`

### 4.7 Batch 기반 주간/월간 랭킹 집계

Redis 기반 일간 랭킹과 별도로, 누적 상품 지표를 스냅샷으로 저장하고 Spring Batch를 통해 주간/월간 랭킹을 생성했습니다.

- 일간 상품 지표 스냅샷 저장
- 직전 주/직전 달 기준으로 랭킹 Materialized View 생성
- 동일 기간을 여러 번 집계해도 중복 저장되지 않도록 테스트
- 배치 파라미터 `baseDate`에 따라 집계 기간을 결정

관련 구현:

- `SnapshotBatchConfig`
- `RankAggregationBatchConfig`
- `RankAggregationService`
- `SnapshotBatchIntegrationTest`
- `RankAggregationBatchIntegrationTest`

## 5. 문제 해결 사례

### 사례 1. 외부 PG 호출 실패와 주문 정합성

**문제**  
주문은 재고 차감과 외부 결제가 함께 발생합니다. 외부 PG 호출을 DB 트랜잭션 안에 오래 묶으면 DB 커넥션 점유 시간이 길어지고, 반대로 트랜잭션을 분리하면 결제 실패 시 재고가 묶이는 문제가 생깁니다.

**해결**  
주문 생성 시 재고를 먼저 선점하고 주문을 `PENDING` 상태로 만든 뒤, PG 결과에 따라 `PAID` 또는 `FAILED`로 전이하도록 설계했습니다. PG 실패/타임아웃은 재고 복구와 주문 실패 처리로 보상했습니다. Circuit Breaker가 열린 경우에는 결제 시도 자체가 불가능한 상태로 판단하여 예외를 발생시키고 트랜잭션 롤백을 유도했습니다.

**검증**  
결제 성공, 결제 실패, 타임아웃, 재고 부족, 타인 주문 조회를 단위 테스트로 검증했습니다. Circuit Breaker는 최소 호출 수, 실패율 임계값, Open/Half-Open 전환 경계값을 별도 테스트로 검증했습니다.

### 사례 2. 이벤트 중복 소비로 인한 상품 지표 드리프트

**문제**  
Kafka 기반 이벤트 처리는 재전송과 중복 소비 가능성이 있으므로 좋아요 수, 판매 수, 랭킹 점수가 중복 반영될 수 있습니다.

**해결**  
이벤트마다 `eventId`를 부여하고, 소비 측에서 처리 완료 이벤트를 `event_handled`에 저장했습니다. 이미 처리한 이벤트는 즉시 skip하고, 오래된 이벤트는 `occurredAt` 기준으로 무시했습니다. 정상 처리된 이벤트만 랭킹 점수 이벤트를 발행하도록 분리했습니다.

**검증**  
EmbeddedKafka를 사용해 동일 이벤트를 두 번 발행했을 때 metrics와 ranking 점수가 한 번만 반영되는 통합 테스트를 작성했습니다.

### 사례 3. 선착순 쿠폰 발급 초과 문제

**문제**  
한정 수량 쿠폰은 여러 사용자가 동시에 요청할 때 발급 수량이 한도를 초과할 수 있습니다.

**해결**  
쿠폰 발급 시 쿠폰 엔티티를 비관적 락으로 조회하고, 발급 가능 여부 확인과 발급 수량 증가를 하나의 트랜잭션으로 묶었습니다. 또한 `requestId` 기반 결과 테이블을 두어 같은 요청이 반복되어도 재처리하지 않도록 했습니다.

**검증**  
100장 쿠폰에 1000명이 동시에 발급 요청하는 테스트를 작성했고, 최종 발급 수량과 실제 사용자 쿠폰 수가 모두 100개인지 검증했습니다.

## 6. 테스트 전략

프로젝트에는 Java 소스 약 280개와 테스트 파일 64개가 포함되어 있습니다. 테스트는 도메인 규칙, 애플리케이션 서비스, 인프라 연동, 배치, 이벤트 파이프라인을 계층별로 나누어 작성했습니다.

주요 테스트 시나리오:

- 동일 상품 동시 주문 시 재고가 정확히 차감되는지 검증
- 같은 쿠폰으로 동시에 주문해도 쿠폰이 한 번만 사용되는지 검증
- 동일 상품에 동시에 좋아요 요청 시 좋아요 수가 정확히 반영되는지 검증
- 선착순 쿠폰 100장에 1000명이 동시 요청해도 100장만 발급되는지 검증
- Kafka 중복 이벤트가 metrics/ranking에 중복 반영되지 않는지 검증
- Spring Batch 재실행 시 동일 기간 랭킹이 중복 생성되지 않는지 검증
- Circuit Breaker의 Open/Half-Open 전환 경계값 검증

## 7. 향후 개선 계획

- 인증/인가를 JWT 또는 OAuth 기반으로 확장하고, 사용자/운영자 권한 경계를 명확히 분리
- 결제 `PENDING` 주문의 만료, 재시도, 보상 정책을 상태 머신으로 분리해 운영 안정성 강화
- 다중 인스턴스 환경에서도 안전하게 동작하도록 Outbox Relay의 락/소유권 처리와 모니터링 지표 보강
