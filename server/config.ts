import { readFile } from 'node:fs/promises';
import path from 'node:path';
import type { AppConfig } from './types';

const configPath = path.resolve(process.cwd(), 'config', 'app.config.json');
const exampleConfigPath = path.resolve(process.cwd(), 'config', 'app.config.example.json');

const assertString = (value: unknown, label: string): string => {
  if (typeof value !== 'string') {
    throw new Error(`Invalid config: ${label} must be a string`);
  }

  return value;
};

export const loadConfig = async (): Promise<AppConfig> => {
  let raw: string;

  try {
    raw = await readFile(configPath, 'utf8');
  } catch (error) {
    const nodeError = error as NodeJS.ErrnoException;

    if (nodeError.code !== 'ENOENT') {
      throw error;
    }

    raw = await readFile(exampleConfigPath, 'utf8');
  }

  const parsed = JSON.parse(raw) as AppConfig;

  assertString(parsed.clickhouse?.url, 'clickhouse.url');
  assertString(parsed.clickhouse?.database, 'clickhouse.database');
  assertString(parsed.clickhouse?.cluster, 'clickhouse.cluster');

  if (!Array.isArray(parsed.kafkaClusters) || parsed.kafkaClusters.length === 0) {
    throw new Error('Invalid config: kafkaClusters must contain at least one cluster');
  }

  for (const cluster of parsed.kafkaClusters) {
    assertString(cluster.id, 'kafkaClusters[].id');
    assertString(cluster.name, 'kafkaClusters[].name');
    assertString(cluster.clientId, 'kafkaClusters[].clientId');

    if (!Array.isArray(cluster.brokers) || cluster.brokers.length === 0) {
      throw new Error(`Invalid config: kafka cluster ${cluster.id} must define brokers`);
    }
  }

  return parsed;
};

export const toPublicConfig = (config: AppConfig) => ({
  clickhouse: {
    url: config.clickhouse.url,
    database: config.clickhouse.database,
    cluster: config.clickhouse.cluster
  },
  kafkaClusters: config.kafkaClusters.map((cluster) => ({
    id: cluster.id,
    name: cluster.name,
    brokers: cluster.brokers
  })),
  defaults: config.defaults
});
