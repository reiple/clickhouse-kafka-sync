export interface ClickHouseConfig {
  url: string;
  username: string;
  password: string;
  database: string;
  cluster: string;
}

export interface KafkaClusterConfig {
  id: string;
  name: string;
  brokers: string[];
  clientId: string;
}

export interface DefaultConfig {
  kafkaFormat: string;
  numConsumers: number;
  threadPerConsumer: number;
  tablePrefix: string;
}

export interface AppConfig {
  clickhouse: ClickHouseConfig;
  kafkaClusters: KafkaClusterConfig[];
  defaults: DefaultConfig;
}

export interface DdlStatement {
  name: string;
  kind: 'table' | 'materialized_view';
  sql: string;
}

export interface DdlResult {
  identifiers: {
    localTable: string;
    distributedTable: string;
    consumerTable: string;
    materializedView: string;
    consumerGroup: string;
  };
  statements: DdlStatement[];
}
