import { mkdirSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import type { DdlStatement } from './types';

export interface ExecutionRecord {
  id: number;
  clusterId: string;
  topic: string;
  status: string;
  ddl: DdlStatement[];
  errorMessage: string | null;
  createdAt: string;
}

const dataDir = path.resolve(process.cwd(), 'data');
const dbPath = path.join(dataDir, 'executions.sqlite');

let database: DatabaseSync | null = null;

export const getDatabase = (): DatabaseSync => {
  if (!database) {
    mkdirSync(dataDir, { recursive: true });
    database = new DatabaseSync(dbPath);
    database.exec(`
      CREATE TABLE IF NOT EXISTS executions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        cluster_id TEXT NOT NULL,
        topic TEXT NOT NULL,
        status TEXT NOT NULL,
        ddl_json TEXT NOT NULL,
        error_message TEXT,
        created_at TEXT NOT NULL
      );
    `);
  }

  return database;
};

export const recordExecution = (input: {
  clusterId: string;
  topic: string;
  status: 'success' | 'failed';
  ddl: DdlStatement[];
  errorMessage?: string;
}): void => {
  const db = getDatabase();
  const statement = db.prepare(`
    INSERT INTO executions (cluster_id, topic, status, ddl_json, error_message, created_at)
    VALUES (?, ?, ?, ?, ?, ?)
  `);

  statement.run(
    input.clusterId,
    input.topic,
    input.status,
    JSON.stringify(input.ddl),
    input.errorMessage ?? null,
    new Date().toISOString()
  );
};

export const listExecutions = (): ExecutionRecord[] => {
  const db = getDatabase();
  const rows = db
    .prepare(
      `SELECT id, cluster_id, topic, status, ddl_json, error_message, created_at
       FROM executions
       ORDER BY id DESC
       LIMIT 20`
    )
    .all() as Array<{
    id: number;
    cluster_id: string;
    topic: string;
    status: string;
    ddl_json: string;
    error_message: string | null;
    created_at: string;
  }>;

  return rows.map((row) => ({
    id: row.id,
    clusterId: row.cluster_id,
    topic: row.topic,
    status: row.status,
    ddl: JSON.parse(row.ddl_json) as DdlStatement[],
    errorMessage: row.error_message,
    createdAt: row.created_at
  }));
};
