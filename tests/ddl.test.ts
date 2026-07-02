import { describe, expect, it } from 'vitest';
import { generateDdl } from '../server/ddl';

const baseConfig = {
  clickhouse: {
    url: 'http://localhost:8123',
    username: 'default',
    password: '',
    database: 'default',
    cluster: 'company_cluster'
  },
  kafkaClusters: [
    {
      id: 'Kafka Prod-1',
      name: 'Kafka Prod 1',
      brokers: ['broker-1:9092', 'broker-2:9092'],
      clientId: 'clickhouse-kafka-sync'
    }
  ],
  defaults: {
    kafkaFormat: 'JSONEachRow',
    numConsumers: 4,
    threadPerConsumer: 1,
    tablePrefix: 'events'
  }
};

describe('generateDdl', () => {
  it('generates statements in the required creation order', () => {
    const result = generateDdl({ clusterId: 'Kafka Prod-1', topic: 'Order.Created' }, baseConfig);

    expect(result.statements).toHaveLength(4);
    expect(result.statements[0].name).toBe('events_local');
    expect(result.statements[1].name).toBe('events');
    expect(result.statements[2].name).toBe('kafka_kafka_prod_1_order_created_consumer');
    expect(result.statements[3].name).toBe('mv_kafka_kafka_prod_1_order_created_to_events_local');
  });

  it('sanitizes topic and cluster names before using them in SQL identifiers', () => {
    const result = generateDdl({ clusterId: 'Kafka Prod-1', topic: 'Order.Created' }, baseConfig);

    expect(result.identifiers.consumerTable).toBe('kafka_kafka_prod_1_order_created_consumer');
    expect(result.identifiers.materializedView).toBe('mv_kafka_kafka_prod_1_order_created_to_events_local');
    expect(result.identifiers.consumerTable).not.toContain('Order.Created');
    expect(result.identifiers.consumerTable).not.toContain('Kafka Prod-1');
  });

  it('uses the selected Kafka cluster brokers and topic in Kafka engine settings', () => {
    const result = generateDdl({ clusterId: 'Kafka Prod-1', topic: 'Order.Created' }, baseConfig);
    const kafkaStatement = result.statements[2].sql;

    expect(kafkaStatement).toContain("kafka_broker_list = 'broker-1:9092,broker-2:9092'");
    expect(kafkaStatement).toContain("kafka_topic_list = 'Order.Created'");
    expect(kafkaStatement).toContain("kafka_group_name = 'clickhouse_kafka_prod_1_order_created'");
  });
});
