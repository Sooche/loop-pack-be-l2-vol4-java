# Eコマース バックエンドシステム

**日本語** · [English](README.en.md) · [한국어](README.ko.md)

商品閲覧、いいね、注文、決済、クーポン、待機列、ランキング集計までを扱うEコマースバックエンドです。
単純なCRUDではなく、コマースで起こりやすい **同時実行制御・冪等性・外部決済の失敗・イベント重複処理・ランキング反映の遅延** といった問題をテストで検証しながら実装しました。

| | |
|---|---|
| 作成者 | 朴 錫鉉（パク・ソッキョン）· [GitHub @SooChe](https://github.com/SooChe) |
| 期間 | 2026.05.09 ~ 2026.07.18 |
| 詳細資料 | [PDF（日本語）](docs/portfolio/portfolio.ja.pdf) · [PORTFOLIO.ko.md](PORTFOLIO.ko.md)（韓国語） |

## ハイライト

- **注文・決済の整合性**: 在庫確保 → `PENDING` → PGの結果に応じて `PAID`/`FAILED`。失敗時は在庫を復元し、Circuit Breakerを適用
- **同時実行制御**: 悲観的ロックで在庫・クーポンの競合を防止。100枚のクーポンに1,000人が同時リクエストしても、ちょうど100枚のみ発行されることを検証
- **イベントパイプライン**: Outbox → Kafka → 商品指標/ランキング。`eventId` による重複消費防止、`occurredAt` によるバージョンガード
- **Redis活用**: Sorted Setによる待機列（`ZADD NX` / `ZRANK` / `ZPOPMIN`）、日次ランキング、商品キャッシュ
- **Spring Batch**: 日次指標スナップショットから週間/月間ランキングを集計。再実行しても重複しない

## 技術スタック

| 区分 | 技術 |
|---|---|
| Language / Framework | Java 21, Spring Boot 3.4.4, Spring MVC, Spring Batch, Spring Security |
| Persistence | MySQL 8.0, Spring Data JPA |
| Cache / Queue | Redis 7.0 |
| Messaging | Kafka 3.5.1, Spring Kafka, Outbox Pattern |
| Reliability | Resilience4j Circuit Breaker, スケジューラによる補償処理 |
| Test | JUnit 5, AssertJ, Mockito, Testcontainers, EmbeddedKafka, Awaitility |
| Build / Infra | Gradle, Docker Compose, Multi Module |

## アーキテクチャ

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

### モジュール構成

| モジュール | 役割 |
|---|---|
| `apps:commerce-api` | 商品、ブランド、いいね、注文、決済、クーポン、待機列のAPI |
| `apps:commerce-batch` | 日/週/月単位の商品指標スナップショットとランキング集計 |
| `apps:commerce-streamer` | Kafkaイベント消費フローを拡張するモジュール |
| `apps:pg-simulator` | 外部決済システムを想定したPGシミュレーター |
| `modules:jpa` `redis` `kafka` | 共通インフラモジュール |
| `supports:*` | Jackson、Loggingの共通設定 |

### 設計原則

- ドメインは何にも依存せず、RepositoryやPaymentGatewayなどのインターフェースの所有権はドメインが持ちます（DIP）。
- パッケージは `domain` / `application` / `infrastructure` に分離し、ドメインの純粋性をテストで検証します。
- Fake Repository / Fake PaymentGateway により、外部依存なしでドメインルールを先に検証します。

## 主な機能

| 機能 | 内容 |
|---|---|
| 商品/ブランド | 状態管理（DRAFT/ACTIVE/DELETED）、権限別の閲覧範囲、並び替え（新着/価格/いいね順）、Redisキャッシュ |
| いいね | 重複リクエストでも冪等。変更時にドメインイベントを発行 |
| 注文/決済 | 在庫ロック、クーポン利用、PG失敗・タイムアウト時の補償、スケジューラが `PENDING` 注文を再確認 |
| 先着クーポン | 悲観的ロック + `requestId` ベースの結果保存で超過・重複発行を防止 |
| 待機列 | Redis Sorted Set、TTL付きEntry Tokenの発行 |
| 指標/ランキング | Outbox + Kafka、冪等な消費、Redis日次ランキング、Batchによる週間/月間ランキング |

## テスト

Javaソース約280本、テストファイル64本。ドメイン・サービス・インフラ・バッチ・イベントパイプラインを層ごとに検証しています。

- 同一商品への同時注文で在庫が正確に減算される
- 同じクーポンで同時に注文しても1回しか使用されない
- 同一商品への同時いいねが正確に反映される
- 100枚のクーポンに1,000人が同時リクエストしても100枚のみ発行される
- 重複したKafkaイベントが指標/ランキングに二重反映されない
- Batchを再実行しても同一期間のランキングが重複生成されない
- Circuit BreakerのOpen/Half-Open遷移の境界値

## 実行方法

事前準備: JDK 21、Docker

```bash
# インフラ起動（MySQL, Redis, Kafka）
docker compose -f docker/infra-compose.yml up -d

# 全テスト実行
./gradlew test

# APIサーバー起動
./gradlew :apps:commerce-api:bootRun
```

モニタリング（Grafanaなど）には `docker/monitoring-compose.yml` を使用します。

## ドキュメント

- [PORTFOLIO.ko.md](PORTFOLIO.ko.md): シーケンス/クラス図、課題解決事例、今後の改善計画を含む詳細資料（韓国語）
