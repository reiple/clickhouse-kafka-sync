import type { DdlResult } from '../../server/types';

export interface PublicKafkaCluster {
  id: string;
  name: string;
  brokers: string[];
}

export interface PublicConfig {
  clickhouse: {
    url: string;
    database: string;
    cluster: string;
  };
  kafkaClusters: PublicKafkaCluster[];
  defaults: {
    kafkaFormat: string;
    numConsumers: number;
    threadPerConsumer: number;
    tablePrefix: string;
  };
}

export interface TopicMetadata {
  name: string;
  partitions: number;
  status: 'available';
}

export interface ExecutionRecord {
  id: number;
  clusterId: string;
  topic: string;
  status: string;
  errorMessage: string | null;
  createdAt: string;
}

const readJson = async <T>(response: Response): Promise<T> => {
  const payload = (await response.json()) as T & { message?: string };

  if (!response.ok) {
    throw new Error(payload.message ?? `Request failed with status ${response.status}`);
  }

  return payload;
};

export const fetchConfig = async (): Promise<PublicConfig> => {
  return readJson<PublicConfig>(await fetch('/api/config'));
};

export const fetchTopics = async (clusterId: string): Promise<TopicMetadata[]> => {
  return readJson<TopicMetadata[]>(
    await fetch(`/api/kafka/${encodeURIComponent(clusterId)}/topics`)
  );
};

export const previewDdl = async (clusterId: string, topic: string): Promise<DdlResult> => {
  return readJson<DdlResult>(
    await fetch('/api/ddl/preview', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ clusterId, topic })
    })
  );
};

export const executeDdl = async (clusterId: string, topic: string): Promise<DdlResult> => {
  const response = await readJson<{ ddl: DdlResult }>(
    await fetch('/api/ddl/execute', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ clusterId, topic })
    })
  );

  return response.ddl;
};

export const fetchExecutions = async (): Promise<ExecutionRecord[]> => {
  return readJson<ExecutionRecord[]>(await fetch('/api/executions'));
};
