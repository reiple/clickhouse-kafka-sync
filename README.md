# ClickHouse Kafka Sync

Kafka topic을 선택하고 ClickHouse 분산 환경에 필요한 ingestion DDL을 생성/실행하는 웹 애플리케이션입니다.

React, Vite, MUI, Zustand 기반의 프론트엔드와 Express, KafkaJS, ClickHouse client, SQLite 기반의 백엔드로 구성되어 있습니다.

![ClickHouse Kafka Sync dashboard](docs/images/app-dashboard.png)

## 주요 기능

- 설정 파일에 여러 Kafka 클러스터 접속 정보를 등록
- 화면에서 Kafka 클러스터 선택
- 선택한 Kafka 클러스터의 topic 목록 조회
- topic 선택 시 ClickHouse DDL 미리보기
- 버튼 클릭으로 ClickHouse에 테이블과 Materialized View 생성
- 실행 이력을 SQLite에 저장

생성되는 ClickHouse 객체는 다음 흐름을 따릅니다.

```text
Kafka topic
  -> Kafka Engine table
  -> Materialized View
  -> ReplicatedMergeTree local table
  -> Distributed table
```

자세한 DDL 구조는 [DDL.md](DDL.md)를 참고하세요.

## 실행 준비

### 1. 의존성 설치

```bash
pnpm install
```

### 2. 설정 파일 생성

`config/app.config.example.json`을 복사해서 로컬 설정 파일을 만듭니다.

```bash
cp config/app.config.example.json config/app.config.json
```

Windows PowerShell에서는 다음처럼 실행할 수 있습니다.

```powershell
Copy-Item config/app.config.example.json config/app.config.json
```

`config/app.config.json`은 `.gitignore`에 포함되어 있으므로 Git에 커밋되지 않습니다.

## ClickHouse 정보 입력 방법

`config/app.config.json`의 `clickhouse` 항목에 ClickHouse 접속 정보를 입력합니다.

```json
{
  "clickhouse": {
    "url": "http://localhost:8123",
    "username": "default",
    "password": "",
    "database": "default",
    "cluster": "company_cluster"
  }
}
```

필드 설명:

| 필드 | 설명 |
| --- | --- |
| `url` | ClickHouse HTTP endpoint입니다. 예: `http://localhost:8123` |
| `username` | ClickHouse 사용자 이름입니다. |
| `password` | ClickHouse 비밀번호입니다. 비밀번호가 없으면 빈 문자열을 사용합니다. |
| `database` | DDL을 실행할 ClickHouse database입니다. |
| `cluster` | `ON CLUSTER`에 사용할 ClickHouse cluster 이름입니다. |

이 앱은 ClickHouse에 다음 DDL을 순서대로 실행합니다.

1. `ReplicatedMergeTree` local table
2. `Distributed` table
3. `Kafka` Engine table
4. `Materialized View`

## Kafka 정보 입력 방법

`kafkaClusters` 배열에 Kafka 클러스터를 여러 개 등록할 수 있습니다.

```json
{
  "kafkaClusters": [
    {
      "id": "kafka_1",
      "name": "Kafka Cluster 1",
      "brokers": ["localhost:9092"],
      "clientId": "clickhouse-kafka-sync"
    },
    {
      "id": "kafka_analytics",
      "name": "Analytics Kafka",
      "brokers": ["analytics-kafka-1:9092", "analytics-kafka-2:9092"],
      "clientId": "clickhouse-kafka-sync"
    }
  ]
}
```

필드 설명:

| 필드 | 설명 |
| --- | --- |
| `id` | 내부 식별자입니다. DDL table/view 이름 생성에도 사용됩니다. |
| `name` | 화면에 표시할 Kafka 클러스터 이름입니다. |
| `brokers` | Kafka broker 목록입니다. |
| `clientId` | KafkaJS Admin client에서 사용할 client id입니다. |

`id`와 topic 이름은 ClickHouse identifier로 사용할 수 있도록 자동으로 소문자, 숫자, underscore 형태로 정리됩니다.

예를 들어:

```text
cluster id: Kafka Prod-1
topic: Order.Created
```

다음과 같은 이름으로 변환됩니다.

```text
kafka_kafka_prod_1_order_created_consumer
mv_kafka_kafka_prod_1_order_created_to_events_local
```

## 기본 DDL 옵션 입력 방법

`defaults` 항목에서 생성되는 DDL의 기본값을 조정할 수 있습니다.

```json
{
  "defaults": {
    "kafkaFormat": "JSONEachRow",
    "numConsumers": 4,
    "threadPerConsumer": 1,
    "tablePrefix": "events"
  }
}
```

필드 설명:

| 필드 | 설명 |
| --- | --- |
| `kafkaFormat` | ClickHouse Kafka Engine의 `kafka_format` 값입니다. |
| `numConsumers` | Kafka Engine의 `kafka_num_consumers` 값입니다. |
| `threadPerConsumer` | Kafka Engine의 `kafka_thread_per_consumer` 값입니다. |
| `tablePrefix` | 저장 테이블 prefix입니다. 기본값 `events`이면 `events_local`, `events`가 생성됩니다. |

## 애플리케이션 실행 방법

터미널을 두 개 열고 각각 실행합니다.

### API 서버 실행

```bash
pnpm server
```

기본 API 서버 주소:

```text
http://localhost:4174
```

### 프론트엔드 실행

```bash
pnpm dev
```

기본 화면 주소:

```text
http://localhost:5173
```

만약 5173 포트가 이미 사용 중이면 Vite가 다른 포트를 자동으로 선택합니다.

## 사용 방법

1. 브라우저에서 프론트엔드 주소를 엽니다.
2. 왼쪽 `Kafka Clusters` 영역에서 Kafka 클러스터를 선택합니다.
3. 가운데 `Topics` 영역에 topic 목록이 표시됩니다.
4. 저장할 topic을 클릭합니다.
5. 오른쪽 `Generated DDL` 영역에서 생성될 ClickHouse DDL을 확인합니다.
6. `Validate` 버튼으로 DDL 생성 가능 여부를 확인합니다.
7. `Create Tables` 버튼을 누르면 ClickHouse에 DDL이 실행됩니다.
8. 실행 결과는 하단 상태 영역과 SQLite 실행 이력에 기록됩니다.

## 실행 이력 저장

DDL 실행 이력은 SQLite에 저장됩니다.

기본 파일 위치:

```text
data/executions.sqlite
```

이 파일은 로컬 실행 데이터이므로 Git에 커밋하지 않습니다.

저장되는 정보:

- Kafka cluster id
- topic
- 실행 상태
- 실행한 DDL JSON
- 오류 메시지
- 실행 시각

## 개발 및 검증

테스트 실행:

```bash
pnpm test
```

프로덕션 빌드 검증:

```bash
pnpm build
```

현재 포함된 테스트는 DDL 생성기의 다음 동작을 검증합니다.

- DDL statement 생성 순서
- ClickHouse identifier sanitize
- Kafka broker/topic/group 설정 반영

## 문제 해결

### topic 목록이 표시되지 않는 경우

- `config/app.config.json`의 Kafka broker 주소를 확인하세요.
- 애플리케이션 서버가 Kafka broker에 네트워크로 접근 가능한지 확인하세요.
- Kafka 인증이 필요한 환경이라면 `server/kafka.ts`의 KafkaJS 설정을 환경에 맞게 확장해야 합니다.

### ClickHouse 테이블 생성이 실패하는 경우

- `clickhouse.url`, `username`, `password`, `database`, `cluster` 값을 확인하세요.
- ClickHouse cluster 이름이 실제 `ON CLUSTER`에서 사용 가능한 이름인지 확인하세요.
- ClickHouse Keeper/ZooKeeper와 `ReplicatedMergeTree` 경로 설정이 운영 환경에 맞는지 확인하세요.
- topic 메시지 포맷이 `defaults.kafkaFormat`과 맞는지 확인하세요.

### DDL은 생성되지만 저장 데이터가 들어오지 않는 경우

- Kafka topic에 실제 메시지가 들어오는지 확인하세요.
- Kafka consumer group offset 상태를 확인하세요.
- ClickHouse Kafka Engine table과 Materialized View가 모두 생성되었는지 확인하세요.
- 메시지 JSON 필드가 현재 DDL의 `key`, `payload`, `event_time` 컬럼과 맞는지 확인하세요.

## 보안 참고사항

- 실제 접속 정보는 `config/app.config.json`에만 입력하세요.
- `config/app.config.json`은 Git에 커밋되지 않도록 `.gitignore`에 포함되어 있습니다.
- 운영 환경에서는 ClickHouse/Kafka 인증 정보와 TLS/SASL 설정을 환경에 맞게 별도로 관리하는 것이 좋습니다.

## 프로젝트 구조

```text
.
├── config/
│   └── app.config.example.json
├── docs/
│   └── images/
│       └── app-dashboard.png
├── server/
│   ├── clickhouse.ts
│   ├── config.ts
│   ├── db.ts
│   ├── ddl.ts
│   ├── index.ts
│   ├── kafka.ts
│   └── types.ts
├── src/
│   ├── api/
│   ├── components/
│   ├── store/
│   ├── App.tsx
│   └── main.tsx
├── tests/
│   └── ddl.test.ts
├── DDL.md
├── package.json
└── README.md
```

