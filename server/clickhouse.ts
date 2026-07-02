import { createClient } from '@clickhouse/client';
import type { AppConfig, DdlStatement } from './types';

export const executeDdlStatements = async (
  config: AppConfig,
  statements: DdlStatement[]
): Promise<void> => {
  const client = createClient({
    url: config.clickhouse.url,
    username: config.clickhouse.username,
    password: config.clickhouse.password,
    database: config.clickhouse.database
  });

  try {
    for (const statement of statements) {
      await client.command({ query: statement.sql });
    }
  } finally {
    await client.close();
  }
};
