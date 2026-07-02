# ClickHouse Kafka Ingestion DDL 설명

이 문서는 분산 ClickHouse 환경에서 여러 Kafka 클러스터와 여러 topic을 저장하기 위한 DDL 구조를 설명한다.

기본 흐름은 다음과 같다.

```text
Kafka topic
  -> Kafka Engine table
  -> Materialized View
  -> ReplicatedMergeTree local table
  -> Distributed table
```

## 1. 실제 저장 테이블

```sql
CREATE TABLE IF NOT EXISTS events_local ON CLUSTER '{cluster}'
(
    kafka_cluster String,
    topic String,
    event_time DateTime64(3),
    key String,
    payload String,
    inserted_at DateTime DEFAULT now()
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/events_local',
    '{replica}'
)
PARTITION BY toYYYYMM(event_time)
ORDER BY (kafka_cluster, topic, event_time)
SETTINGS index_granularity = 8192;
```

`events_local`은 Kafka에서 읽은 데이터를 실제로 저장하는 로컬 테이블이다.

- `ON CLUSTER '{cluster}'`: ClickHouse 클러스터 전체 노드에 동일한 DDL을 실행한다.
- `kafka_cluster`: 어떤 Kafka 클러스터에서 온 데이터인지 구분한다.
- `topic`: 어떤 Kafka topic에서 온 데이터인지 구분한다.
- `event_time`: 이벤트 발생 시각이다. 월 단위 파티션과 정렬 키에 사용된다.
- `key`: Kafka message key 또는 업무상 식별자다.
- `payload`: 원본 메시지 본문이다.
- `inserted_at`: ClickHouse에 적재된 시각이다.
- `ReplicatedMergeTree`: shard 내부 replica 간 복제를 지원하는 저장 엔진이다.
- `PARTITION BY toYYYYMM(event_time)`: 월 단위로 파티션을 나누어 삭제, 조회, 보관 정책을 관리하기 쉽게 한다.
- `ORDER BY (kafka_cluster, topic, event_time)`: Kafka 클러스터, topic, 시간 조건 조회에 맞춘 정렬 키다.

## 2. 분산 조회 테이블

```sql
CREATE TABLE IF NOT EXISTS events ON CLUSTER '{cluster}'
AS events_local
ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    events_local,
    cityHash64(kafka_cluster, topic, key)
);
```

`events`는 전체 ClickHouse 클러스터에 분산 저장된 데이터를 조회하기 위한 테이블이다.

- 실제 데이터는 `events_local`에 저장된다.
- 사용자는 보통 `events`를 조회한다.
- `Distributed` 엔진은 클러스터의 여러 shard에 있는 `events_local`을 하나의 테이블처럼 보여준다.
- `cityHash64(kafka_cluster, topic, key)`는 insert 시 shard를 고르게 나누기 위한 sharding key다.

## 3. Kafka Engine 테이블

Kafka topic을 읽기 위한 ingestion 전용 테이블이다. 이 테이블은 영구 저장소가 아니라 Kafka consumer 역할을 한다.

예를 들어 `kafka_1` 클러스터의 `topic_a`를 읽는 경우:

```sql
CREATE TABLE IF NOT EXISTS kafka_1_topic_a_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka1-broker1:9092,kafka1-broker2:9092,kafka1-broker3:9092',
    kafka_topic_list = 'topic_a',
    kafka_group_name = 'clickhouse_kafka_1_topic_a',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4,
    kafka_thread_per_consumer = 1;
```

주요 설정은 다음과 같다.

- `kafka_broker_list`: 읽을 Kafka 클러스터의 broker 목록이다.
- `kafka_topic_list`: 읽을 topic 목록이다.
- `kafka_group_name`: ClickHouse Kafka consumer group 이름이다. topic별로 고유하게 두는 것이 안전하다.
- `kafka_format`: Kafka 메시지 포맷이다. 예시는 `JSONEachRow`를 사용한다.
- `kafka_num_consumers`: ClickHouse가 생성할 Kafka consumer 수다. topic partition 수와 ClickHouse 노드 수를 고려해 조정한다.
- `kafka_thread_per_consumer`: consumer별 thread 사용 여부다.

## 4. Materialized View

Kafka Engine 테이블에서 읽은 데이터를 실제 저장 테이블인 `events_local`로 넣는다.

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_1_topic_a_to_events_local
ON CLUSTER '{cluster}'
TO events_local
AS
SELECT
    'kafka_1' AS kafka_cluster,
    'topic_a' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_1_topic_a_consumer;
```

이 Materialized View는 Kafka Engine 테이블에 메시지가 들어오는 즉시 `SELECT` 결과를 `events_local`에 적재한다.

- `kafka_cluster`와 `topic`을 상수로 넣어 원천을 구분한다.
- 실제 저장은 `TO events_local`을 통해 `ReplicatedMergeTree` 테이블에 수행된다.
- Kafka Engine 테이블을 직접 조회하는 방식보다 Materialized View로 저장 테이블에 적재하는 방식이 운영에 적합하다.

## 5. 여러 topic을 하나의 Kafka Engine 테이블에서 읽는 방식

Kafka 클러스터 하나에 여러 topic이 있고 메시지 스키마가 동일하다면 topic들을 하나의 Kafka Engine 테이블로 묶을 수 있다.

```sql
CREATE TABLE IF NOT EXISTS kafka_1_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka1-broker1:9092,kafka1-broker2:9092,kafka1-broker3:9092',
    kafka_topic_list = 'topic_a,topic_b,topic_c',
    kafka_group_name = 'clickhouse_kafka_1_all_topics',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 8,
    kafka_thread_per_consumer = 1;
```

ClickHouse 버전에서 Kafka virtual column인 `_topic`을 사용할 수 있다면 원본 topic을 다음처럼 저장할 수 있다.

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_1_to_events_local
ON CLUSTER '{cluster}'
TO events_local
AS
SELECT
    'kafka_1' AS kafka_cluster,
    _topic AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_1_consumer;
```

이 방식은 테이블 수를 줄일 수 있지만 모든 topic의 메시지 스키마가 동일하거나 호환되어야 한다.

## 6. N개 Kafka 클러스터와 M개 topic에 대한 일반화

Kafka 클러스터가 `N`개이고 각 Kafka 클러스터마다 topic이 `M`개라면 다음 패턴을 반복 생성한다.

```sql
CREATE TABLE kafka_{i}_topic_{j}_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_i_brokers}',
    kafka_topic_list = '{topic_j}',
    kafka_group_name = 'clickhouse_kafka_{i}_topic_{j}',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4;
```

```sql
CREATE MATERIALIZED VIEW mv_kafka_{i}_topic_{j}_to_events_local
ON CLUSTER '{cluster}'
TO events_local
AS
SELECT
    'kafka_{i}' AS kafka_cluster,
    '{topic_j}' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_{i}_topic_{j}_consumer;
```

즉, 공통 저장 테이블은 하나로 유지하고 Kafka source별 ingestion 테이블과 Materialized View만 추가한다.

## 7. 운영 시 고려사항

- topic별 메시지 스키마가 다르면 topic군별로 별도의 저장 테이블을 나누는 것이 좋다.
- `kafka_num_consumers`는 Kafka partition 수보다 과도하게 크게 잡아도 실효성이 낮다.
- consumer group 이름은 Kafka 클러스터와 topic 조합별로 충돌하지 않게 관리한다.
- `events_local`의 `ORDER BY`는 주요 조회 조건에 맞게 조정해야 한다.
- 보관 기간이 명확하다면 `TTL` 설정을 추가할 수 있다.
- 장애 복구와 offset 처리는 Kafka Engine과 consumer group 상태에 영향을 받으므로 운영 환경에서 재처리 정책을 별도로 정해야 한다.

