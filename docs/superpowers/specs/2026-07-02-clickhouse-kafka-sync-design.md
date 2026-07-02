# ClickHouse Kafka Sync Web App Design

## Goal

Build a local web application that lets an operator select a configured Kafka cluster, browse its topics, select one topic, preview generated ClickHouse DDL, and execute those DDL statements to create ingestion tables for the selected topic.

The app uses React, Vite, MUI, Zustand, SQLite, and a small Node backend.

## User Flow

1. Operator opens the app.
2. App loads configured Kafka clusters and ClickHouse connection metadata from a config file.
3. Operator selects one Kafka cluster.
4. Backend connects to Kafka and returns topic metadata.
5. Operator selects one topic.
6. App previews generated ClickHouse DDL:
   - replicated local storage table
   - distributed query table
   - Kafka Engine source table
   - materialized view into the local table
7. Operator clicks Validate to check that required config and generated SQL are available.
8. Operator clicks Create Tables.
9. Backend executes the generated DDL statements against ClickHouse and records the run in SQLite.
10. UI shows execution status and any error details.

## Architecture

```text
React + Vite + MUI
  -> Zustand app store
  -> Node/Express API
      -> config/app.config.json
      -> KafkaJS Admin client
      -> ClickHouse HTTP client
      -> SQLite execution history
```

## Frontend

The UI follows the approved operational dashboard mockup:

- left cluster navigation
- center topic table
- right generated DDL preview
- bottom action/status area

Primary frontend modules:

- `src/App.tsx`: app shell composition
- `src/store/useAppStore.ts`: selected cluster/topic, topics, generated DDL, execution state
- `src/api/client.ts`: typed API wrapper
- `src/components/ClusterSidebar.tsx`: Kafka cluster list
- `src/components/TopicTable.tsx`: topic metadata table
- `src/components/DdlPreview.tsx`: generated SQL preview
- `src/components/ActionBar.tsx`: validate/create buttons and status

## Backend

The backend is an Express server.

Primary backend modules:

- `server/index.ts`: server bootstrap
- `server/config.ts`: load and validate `config/app.config.json`
- `server/kafka.ts`: list Kafka topics with KafkaJS
- `server/ddl.ts`: generate ClickHouse DDL statements
- `server/clickhouse.ts`: execute DDL statements through ClickHouse client
- `server/db.ts`: SQLite database setup and execution history

## Config File

The application reads Kafka and ClickHouse connection data from `config/app.config.json`.

Example:

```json
{
  "clickhouse": {
    "url": "http://localhost:8123",
    "username": "default",
    "password": "",
    "database": "default",
    "cluster": "company_cluster"
  },
  "kafkaClusters": [
    {
      "id": "kafka_1",
      "name": "Kafka Cluster 1",
      "brokers": ["localhost:9092"],
      "clientId": "clickhouse-kafka-sync"
    }
  ],
  "defaults": {
    "kafkaFormat": "JSONEachRow",
    "numConsumers": 4,
    "threadPerConsumer": 1,
    "tablePrefix": "events"
  }
}
```

## API Contract

### `GET /api/config`

Returns configured Kafka clusters without secrets.

### `GET /api/kafka/:clusterId/topics`

Returns topic metadata for a configured Kafka cluster.

Response shape:

```json
[
  {
    "name": "orders",
    "partitions": 12,
    "status": "available"
  }
]
```

### `POST /api/ddl/preview`

Request:

```json
{
  "clusterId": "kafka_1",
  "topic": "orders"
}
```

Returns generated DDL statements.

### `POST /api/ddl/execute`

Request:

```json
{
  "clusterId": "kafka_1",
  "topic": "orders"
}
```

Generates and executes DDL statements in order, then records the result in SQLite.

### `GET /api/executions`

Returns recent execution history.

## DDL Generation Rules

The generated SQL is based on `DDL.md`.

Names are sanitized before use:

- Kafka cluster id: lower-case letters, numbers, and underscores
- topic: lower-case letters, numbers, and underscores
- consumer table: `kafka_<cluster_id>_<topic>_consumer`
- materialized view: `mv_kafka_<cluster_id>_<topic>_to_<table_prefix>_local`
- local table: `<table_prefix>_local`
- distributed table: `<table_prefix>`

The local storage and distributed tables are generated with `IF NOT EXISTS`, so multiple topics can share the same destination table.

## SQLite

SQLite stores execution history only. It does not store Kafka messages.

Table:

```sql
CREATE TABLE IF NOT EXISTS executions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  cluster_id TEXT NOT NULL,
  topic TEXT NOT NULL,
  status TEXT NOT NULL,
  ddl_json TEXT NOT NULL,
  error_message TEXT,
  created_at TEXT NOT NULL
);
```

## Error Handling

- Missing or invalid config returns a clear API error.
- Kafka connection failure appears in the topic table area.
- DDL preview failure disables Create Tables.
- ClickHouse execution runs statements sequentially and stops on the first failed statement.
- Failed executions are recorded in SQLite with the error message.

## Testing And Verification

Implementation should include:

- DDL generator unit tests for sanitized names and statement ordering.
- Backend smoke test for config loading.
- Frontend build verification.
- Manual browser check for cluster selection, topic selection, DDL preview, and create action state.

## Out Of Scope

- Editing Kafka or ClickHouse config from the UI.
- Streaming Kafka messages into SQLite.
- Authentication and user management.
- Arbitrary SQL editing before execution.
- Schema inference from Kafka payloads.

