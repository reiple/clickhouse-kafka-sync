import express from 'express';
import { executeDdlStatements } from './clickhouse';
import { loadConfig, toPublicConfig } from './config';
import { generateDdl } from './ddl';
import { listExecutions, recordExecution } from './db';
import { listTopics } from './kafka';

const app = express();
const port = Number(process.env.PORT ?? 4174);

app.use(express.json());

const asyncRoute =
  <T>(
    handler: (request: express.Request, response: express.Response) => Promise<T>
  ): express.RequestHandler =>
  (request, response, next) => {
    handler(request, response).catch(next);
  };

app.get(
  '/api/config',
  asyncRoute(async (_request, response) => {
    const config = await loadConfig();
    response.json(toPublicConfig(config));
  })
);

app.get(
  '/api/kafka/:clusterId/topics',
  asyncRoute(async (request, response) => {
    const config = await loadConfig();
    const cluster = config.kafkaClusters.find((item) => item.id === request.params.clusterId);

    if (!cluster) {
      response.status(404).json({ message: `Kafka cluster not found: ${request.params.clusterId}` });
      return;
    }

    const topics = await listTopics(cluster);
    response.json(topics);
  })
);

app.post(
  '/api/ddl/preview',
  asyncRoute(async (request, response) => {
    const config = await loadConfig();
    const result = generateDdl(request.body, config);
    response.json(result);
  })
);

app.post(
  '/api/ddl/execute',
  asyncRoute(async (request, response) => {
    const config = await loadConfig();
    const result = generateDdl(request.body, config);

    try {
      await executeDdlStatements(config, result.statements);
      recordExecution({
        clusterId: request.body.clusterId,
        topic: request.body.topic,
        status: 'success',
        ddl: result.statements
      });
      response.json({ status: 'success', ddl: result });
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Unknown ClickHouse execution error';
      recordExecution({
        clusterId: request.body.clusterId,
        topic: request.body.topic,
        status: 'failed',
        ddl: result.statements,
        errorMessage: message
      });
      response.status(500).json({ status: 'failed', message, ddl: result });
    }
  })
);

app.get('/api/executions', (_request, response) => {
  response.json(listExecutions());
});

app.use((error: unknown, _request: express.Request, response: express.Response, _next: express.NextFunction) => {
  const message = error instanceof Error ? error.message : 'Unexpected server error';
  response.status(500).json({ message });
});

app.listen(port, () => {
  console.log(`ClickHouse Kafka Sync API listening on http://localhost:${port}`);
});
