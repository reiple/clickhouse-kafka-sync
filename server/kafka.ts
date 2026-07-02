import { Kafka } from 'kafkajs';
import type { KafkaClusterConfig } from './types';

export interface TopicMetadata {
  name: string;
  partitions: number;
  status: 'available';
}

export const listTopics = async (cluster: KafkaClusterConfig): Promise<TopicMetadata[]> => {
  const kafka = new Kafka({
    clientId: cluster.clientId,
    brokers: cluster.brokers,
    connectionTimeout: 5000,
    requestTimeout: 5000
  });
  const admin = kafka.admin();

  await admin.connect();

  try {
    const metadata = await admin.fetchTopicMetadata();

    return metadata.topics
      .filter((topic) => !topic.name.startsWith('__'))
      .map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.length,
        status: 'available' as const
      }))
      .sort((left, right) => left.name.localeCompare(right.name));
  } finally {
    await admin.disconnect();
  }
};
