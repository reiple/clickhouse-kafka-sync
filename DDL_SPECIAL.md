# 여러 Kafka 클러스터의 같은 topic을 하나의 ClickHouse 테이블에서 보는 방법

이 문서는 `DDL.md`의 기본 구조를 확장하여, **Kafka 클러스터가 N개이고 각 Kafka 클러스터에 같은 이름의 topic이 존재할 때**, 해당 topic 데이터를 ClickHouse의 하나의 테이블에서 통합 저장/조회하는 방법을 설명한다.

예를 들어 다음과 같은 상황을 가정한다.

```text
kafka_1.order_events
kafka_2.order_events
kafka_3.order_events
...
kafka_N.order_events
```

이때 ClickHouse에서는 다음처럼 하나의 통합 테이블로 조회한다.

```sql
SELECT *
FROM order_events
WHERE topic = 'order_events';
```

단, 원천 Kafka 클러스터를 구분할 수 있도록 `kafka_cluster` 컬럼을 반드시 함께 저장한다.

## 1. 전체 구조

권장 구조는 다음과 같다.

```text
kafka_1.order_events -> kafka_1_order_events_consumer -> mv_kafka_1_order_events_to_order_events_local
kafka_2.order_events -> kafka_2_order_events_consumer -> mv_kafka_2_order_events_to_order_events_local
kafka_3.order_events -> kafka_3_order_events_consumer -> mv_kafka_3_order_events_to_order_events_local
...
kafka_N.order_events -> kafka_N_order_events_consumer -> mv_kafka_N_order_events_to_order_events_local

모든 MV가 같은 테이블에 적재:

order_events_local
  -> order_events
```

핵심은 다음과 같다.

- Kafka 클러스터별로 Kafka Engine table은 따로 만든다.
- Kafka 클러스터별로 Materialized View도 따로 만든다.
- 실제 저장 테이블은 하나만 둔다.
- 조회용 Distributed table도 하나만 둔다.
- 저장 테이블에는 `kafka_cluster` 컬럼을 넣어 원천 Kafka 클러스터를 구분한다.

## 2. 공통 저장 테이블

아래 테이블은 모든 Kafka 클러스터의 같은 topic 데이터를 저장하는 실제 저장소다.

예시는 topic 이름이 `order_events`인 경우다.

```sql
CREATE TABLE IF NOT EXISTS order_events_local ON CLUSTER '{cluster}'
(
    kafka_cluster String,
    topic String,
    event_time DateTime64(3),
    key String,
    payload String,
    inserted_at DateTime DEFAULT now()
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/order_events_local',
    '{replica}'
)
PARTITION BY toYYYYMM(event_time)
ORDER BY (topic, kafka_cluster, event_time, key)
SETTINGS index_granularity = 8192;
```

컬럼 설명:

- `kafka_cluster`: 메시지를 읽은 Kafka 클러스터 식별자다. 예: `kafka_1`, `kafka_2`.
- `topic`: Kafka topic 이름이다. 이 문서의 예시에서는 모두 `order_events`가 된다.
- `event_time`: 이벤트 발생 시각이다.
- `key`: Kafka message key 또는 업무 식별자다.
- `payload`: 원본 메시지 본문이다.
- `inserted_at`: ClickHouse에 적재된 시각이다.

`ORDER BY`에 `kafka_cluster`를 포함하는 이유는 같은 topic이라도 원천 Kafka 클러스터별 조회가 자주 발생할 수 있기 때문이다.

## 3. 통합 조회용 Distributed 테이블

분산 ClickHouse 환경에서는 사용자가 `order_events_local`을 직접 조회하지 않고, 보통 `order_events`를 조회한다.

```sql
CREATE TABLE IF NOT EXISTS order_events ON CLUSTER '{cluster}'
AS order_events_local
ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    order_events_local,
    cityHash64(topic, kafka_cluster, key)
);
```

조회 예시:

```sql
-- 모든 Kafka 클러스터에서 들어온 order_events 조회
SELECT
    kafka_cluster,
    topic,
    event_time,
    key,
    payload
FROM order_events
WHERE topic = 'order_events'
ORDER BY event_time DESC
LIMIT 100;
```

```sql
-- 특정 Kafka 클러스터 데이터만 조회
SELECT *
FROM order_events
WHERE topic = 'order_events'
  AND kafka_cluster = 'kafka_2'
ORDER BY event_time DESC
LIMIT 100;
```

```sql
-- Kafka 클러스터별 유입량 비교
SELECT
    kafka_cluster,
    count() AS rows
FROM order_events
WHERE topic = 'order_events'
GROUP BY kafka_cluster
ORDER BY kafka_cluster;
```

## 4. Kafka 클러스터별 Kafka Engine 테이블

Kafka Engine table은 Kafka 클러스터마다 하나씩 만든다.

예를 들어 `kafka_1`의 `order_events` topic을 읽는 Kafka Engine table은 다음과 같다.

```sql
CREATE TABLE IF NOT EXISTS kafka_1_order_events_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka1-broker1:9092,kafka1-broker2:9092,kafka1-broker3:9092',
    kafka_topic_list = 'order_events',
    kafka_group_name = 'clickhouse_kafka_1_order_events',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4,
    kafka_thread_per_consumer = 1;
```

`kafka_2`의 같은 topic을 읽는 경우:

```sql
CREATE TABLE IF NOT EXISTS kafka_2_order_events_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka2-broker1:9092,kafka2-broker2:9092,kafka2-broker3:9092',
    kafka_topic_list = 'order_events',
    kafka_group_name = 'clickhouse_kafka_2_order_events',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4,
    kafka_thread_per_consumer = 1;
```

주의할 점:

- `kafka_broker_list`는 Kafka 클러스터마다 달라야 한다.
- `kafka_topic_list`는 같은 topic 이름을 사용한다.
- `kafka_group_name`은 Kafka 클러스터별로 반드시 다르게 둔다.
- Kafka Engine table 이름도 Kafka 클러스터별로 다르게 둔다.

## 5. Kafka 클러스터별 Materialized View

Kafka Engine table에서 읽은 데이터를 같은 저장 테이블인 `order_events_local`에 넣는다.

`kafka_1`용 Materialized View:

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_1_order_events_to_order_events_local
ON CLUSTER '{cluster}'
TO order_events_local
AS
SELECT
    'kafka_1' AS kafka_cluster,
    'order_events' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_1_order_events_consumer;
```

`kafka_2`용 Materialized View:

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_2_order_events_to_order_events_local
ON CLUSTER '{cluster}'
TO order_events_local
AS
SELECT
    'kafka_2' AS kafka_cluster,
    'order_events' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_2_order_events_consumer;
```

이렇게 하면 여러 Kafka 클러스터의 같은 topic이 모두 하나의 `order_events_local` 테이블에 적재된다.

## 6. N개 Kafka 클러스터에 대한 일반화

Kafka 클러스터가 `N`개이고 같은 topic 이름이 `{topic}`이라고 하면, 공통 저장 테이블은 한 번만 만든다.

```sql
CREATE TABLE IF NOT EXISTS {topic}_local ON CLUSTER '{cluster}'
(
    kafka_cluster String,
    topic String,
    event_time DateTime64(3),
    key String,
    payload String,
    inserted_at DateTime DEFAULT now()
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/{topic}_local',
    '{replica}'
)
PARTITION BY toYYYYMM(event_time)
ORDER BY (topic, kafka_cluster, event_time, key)
SETTINGS index_granularity = 8192;
```

```sql
CREATE TABLE IF NOT EXISTS {topic} ON CLUSTER '{cluster}'
AS {topic}_local
ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    {topic}_local,
    cityHash64(topic, kafka_cluster, key)
);
```

그리고 Kafka 클러스터 `i`마다 아래 DDL을 반복 생성한다.

```sql
CREATE TABLE IF NOT EXISTS kafka_{i}_{topic}_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{kafka_i_brokers}',
    kafka_topic_list = '{topic}',
    kafka_group_name = 'clickhouse_kafka_{i}_{topic}',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4,
    kafka_thread_per_consumer = 1;
```

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_{i}_{topic}_to_{topic}_local
ON CLUSTER '{cluster}'
TO {topic}_local
AS
SELECT
    'kafka_{i}' AS kafka_cluster,
    '{topic}' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_{i}_{topic}_consumer;
```

## 7. 전체 예시

아래는 3개 Kafka 클러스터의 `order_events` topic을 하나의 ClickHouse 테이블에서 보는 예시다.

```sql
CREATE TABLE IF NOT EXISTS order_events_local ON CLUSTER '{cluster}'
(
    kafka_cluster String,
    topic String,
    event_time DateTime64(3),
    key String,
    payload String,
    inserted_at DateTime DEFAULT now()
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/order_events_local',
    '{replica}'
)
PARTITION BY toYYYYMM(event_time)
ORDER BY (topic, kafka_cluster, event_time, key);
```

```sql
CREATE TABLE IF NOT EXISTS order_events ON CLUSTER '{cluster}'
AS order_events_local
ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    order_events_local,
    cityHash64(topic, kafka_cluster, key)
);
```

```sql
CREATE TABLE IF NOT EXISTS kafka_1_order_events_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka1-broker1:9092,kafka1-broker2:9092',
    kafka_topic_list = 'order_events',
    kafka_group_name = 'clickhouse_kafka_1_order_events',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4;
```

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_1_order_events_to_order_events_local
ON CLUSTER '{cluster}'
TO order_events_local
AS
SELECT
    'kafka_1' AS kafka_cluster,
    'order_events' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_1_order_events_consumer;
```

```sql
CREATE TABLE IF NOT EXISTS kafka_2_order_events_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka2-broker1:9092,kafka2-broker2:9092',
    kafka_topic_list = 'order_events',
    kafka_group_name = 'clickhouse_kafka_2_order_events',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4;
```

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_2_order_events_to_order_events_local
ON CLUSTER '{cluster}'
TO order_events_local
AS
SELECT
    'kafka_2' AS kafka_cluster,
    'order_events' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_2_order_events_consumer;
```

```sql
CREATE TABLE IF NOT EXISTS kafka_3_order_events_consumer ON CLUSTER '{cluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka3-broker1:9092,kafka3-broker2:9092',
    kafka_topic_list = 'order_events',
    kafka_group_name = 'clickhouse_kafka_3_order_events',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4;
```

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_3_order_events_to_order_events_local
ON CLUSTER '{cluster}'
TO order_events_local
AS
SELECT
    'kafka_3' AS kafka_cluster,
    'order_events' AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM kafka_3_order_events_consumer;
```

## 8. 하나의 Kafka Engine table에 여러 Kafka 클러스터를 넣을 수 있는가?

일반적으로 권장하지 않는다.

ClickHouse Kafka Engine의 `kafka_broker_list`는 하나의 Kafka 클러스터 broker 목록을 가정하고 운영하는 것이 안전하다. 서로 다른 Kafka 클러스터의 broker들을 하나의 `kafka_broker_list`에 섞으면 다음 문제가 생길 수 있다.

- 클러스터별 metadata가 섞여 topic/partition 해석이 불명확해질 수 있다.
- 장애 격리가 어렵다.
- consumer group 관리가 어려워진다.
- 클러스터별 인증/SASL/TLS 설정이 다를 경우 구성하기 어렵다.

따라서 **Kafka 클러스터별 Kafka Engine table을 따로 만들고, Materialized View만 같은 저장 테이블로 보내는 방식**을 권장한다.

## 9. 중복 데이터와 식별자 설계

여러 Kafka 클러스터에 같은 topic이 있을 때, Kafka message key가 같더라도 서로 다른 원천 데이터일 수 있다.

따라서 고유 식별이 필요하다면 다음 조합을 기준으로 판단하는 것이 안전하다.

```text
kafka_cluster + topic + key + event_time
```

중복 제거가 필요하다면 운영 요구사항에 따라 다음 중 하나를 선택할 수 있다.

### 단순 append 저장

대부분의 Kafka ingestion에는 `ReplicatedMergeTree` append 저장이 적합하다.

```sql
ENGINE = ReplicatedMergeTree(...)
ORDER BY (topic, kafka_cluster, event_time, key)
```

### 최신 값만 유지

업무 key 기준으로 최신 값만 보고 싶다면 별도의 집계/조회 테이블을 두거나 `ReplacingMergeTree`를 검토할 수 있다.

```sql
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/order_events_latest_local',
    '{replica}',
    inserted_at
)
ORDER BY (topic, kafka_cluster, key);
```

다만 `ReplacingMergeTree`는 즉시 중복 제거를 보장하는 엔진이 아니므로, 조회 시점과 merge 상태를 고려해야 한다.

## 10. 운영 시 고려사항

- 모든 Kafka 클러스터의 같은 topic이 동일한 메시지 스키마를 가진다는 전제가 필요하다.
- Kafka 클러스터마다 인증, TLS, SASL 설정이 다르면 Kafka Engine table을 더 세분화해야 한다.
- `kafka_group_name`은 Kafka 클러스터별로 유일해야 한다.
- 특정 Kafka 클러스터 장애가 전체 ingestion을 막지 않도록 Kafka Engine table을 분리하는 것이 좋다.
- ClickHouse 조회 시 원천 구분을 위해 `kafka_cluster` 조건을 자주 사용할 수 있다.
- 보관 정책이 필요하면 `order_events_local`에 `TTL`을 추가한다.

예시:

```sql
ALTER TABLE order_events_local ON CLUSTER '{cluster}'
MODIFY TTL event_time + INTERVAL 90 DAY;
```

