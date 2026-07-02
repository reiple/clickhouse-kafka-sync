import type { AppConfig, DdlResult } from './types';

export interface GenerateDdlInput {
  clusterId: string;
  topic: string;
}

const sanitizeIdentifier = (value: string): string => {
  const normalized = value
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');

  return normalized || 'unnamed';
};

const sqlString = (value: string): string => `'${value.replace(/'/g, "''")}'`;

export const generateDdl = (input: GenerateDdlInput, config: AppConfig): DdlResult => {
  const kafkaCluster = config.kafkaClusters.find((cluster) => cluster.id === input.clusterId);

  if (!kafkaCluster) {
    throw new Error(`Kafka cluster not found: ${input.clusterId}`);
  }

  const clusterIdentifier = sanitizeIdentifier(kafkaCluster.id);
  const topicIdentifier = sanitizeIdentifier(input.topic);
  const tablePrefix = sanitizeIdentifier(config.defaults.tablePrefix);
  const localTable = `${tablePrefix}_local`;
  const distributedTable = tablePrefix;
  const consumerTable = `kafka_${clusterIdentifier}_${topicIdentifier}_consumer`;
  const materializedView = `mv_kafka_${clusterIdentifier}_${topicIdentifier}_to_${localTable}`;
  const consumerGroup = `clickhouse_${clusterIdentifier}_${topicIdentifier}`;
  const clickhouseCluster = config.clickhouse.cluster;

  const statements = [
    {
      name: localTable,
      kind: 'table' as const,
      sql: `CREATE TABLE IF NOT EXISTS ${localTable} ON CLUSTER '${clickhouseCluster}'
(
    kafka_cluster String,
    topic String,
    event_time DateTime64(3),
    key String,
    payload String,
    inserted_at DateTime DEFAULT now()
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/${localTable}',
    '{replica}'
)
PARTITION BY toYYYYMM(event_time)
ORDER BY (kafka_cluster, topic, event_time)
SETTINGS index_granularity = 8192;`
    },
    {
      name: distributedTable,
      kind: 'table' as const,
      sql: `CREATE TABLE IF NOT EXISTS ${distributedTable} ON CLUSTER '${clickhouseCluster}'
AS ${localTable}
ENGINE = Distributed(
    '${clickhouseCluster}',
    currentDatabase(),
    ${localTable},
    cityHash64(kafka_cluster, topic, key)
);`
    },
    {
      name: consumerTable,
      kind: 'table' as const,
      sql: `CREATE TABLE IF NOT EXISTS ${consumerTable} ON CLUSTER '${clickhouseCluster}'
(
    key String,
    payload String,
    event_time DateTime64(3)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = ${sqlString(kafkaCluster.brokers.join(','))},
    kafka_topic_list = ${sqlString(input.topic)},
    kafka_group_name = ${sqlString(consumerGroup)},
    kafka_format = ${sqlString(config.defaults.kafkaFormat)},
    kafka_num_consumers = ${config.defaults.numConsumers},
    kafka_thread_per_consumer = ${config.defaults.threadPerConsumer};`
    },
    {
      name: materializedView,
      kind: 'materialized_view' as const,
      sql: `CREATE MATERIALIZED VIEW IF NOT EXISTS ${materializedView}
ON CLUSTER '${clickhouseCluster}'
TO ${localTable}
AS
SELECT
    ${sqlString(kafkaCluster.id)} AS kafka_cluster,
    ${sqlString(input.topic)} AS topic,
    event_time,
    key,
    payload,
    now() AS inserted_at
FROM ${consumerTable};`
    }
  ];

  return {
    identifiers: {
      localTable,
      distributedTable,
      consumerTable,
      materializedView,
      consumerGroup
    },
    statements
  };
};
