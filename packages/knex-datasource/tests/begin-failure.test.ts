import { DBOS } from '@dbos-inc/dbos-sdk';
import { Client } from 'pg';
import { KnexDataSource } from '..';
import { dropDB, ensureDB } from './test-helpers';

type QueryCallback = (error: Error | null, result?: unknown) => void;
type PgConnection = { query: (config: string | { text: string }, ...rest: unknown[]) => unknown };

let failNextBegin = false;

// Fails the next BEGIN the way a connection dropped mid-BEGIN would, after knex has already validated the connection.
function failBeginOnce(connection: PgConnection, done: (error: Error | null, connection: PgConnection) => void) {
  const query = connection.query.bind(connection);
  connection.query = (config, ...rest) => {
    const text = typeof config === 'string' ? config : config.text;
    if (failNextBegin && /^BEGIN/i.test(text)) {
      failNextBegin = false;
      const callback = rest.find((arg): arg is QueryCallback => typeof arg === 'function');
      const error = new Error('Connection terminated unexpectedly');
      if (callback) return void setImmediate(() => callback(error));
      return Promise.reject(error);
    }
    return query(config, ...rest);
  };
  done(null, connection);
}

const config = {
  client: 'pg',
  connection: { user: 'postgres', database: 'knex_ds_test_begin_failure' },
  pool: { min: 0, max: 1, afterCreate: failBeginOnce },
};
const dataSource = new KnexDataSource('begin-failure-test', config);

let functionRuns = 0;

async function countRuns() {
  functionRuns++;
  await dataSource.client.raw('SELECT 1');
  return functionRuns;
}

const regCountRuns = dataSource.registerTransaction(countRuns);

async function countRunsWorkflow() {
  return await regCountRuns();
}

const regCountRunsWorkflow = DBOS.registerWorkflow(countRunsWorkflow);

describe('KnexDataSource BEGIN failure', () => {
  beforeAll(async () => {
    const admin = new Client({ user: config.connection.user, database: 'postgres' });
    await admin.connect();
    try {
      await dropDB(admin, 'knex_begin_failure_test_dbos_sys', true);
      await dropDB(admin, config.connection.database, true);
      await ensureDB(admin, config.connection.database);
    } finally {
      await admin.end();
    }
  });

  // knex runs the transaction callback even after BEGIN fails, which must not run the user function twice on retry.
  test('retries a failed BEGIN without running the function in the failed attempt', async () => {
    DBOS.setConfig({ name: 'knex-begin-failure-test' });
    await DBOS.launch();
    try {
      failNextBegin = true;
      const handle = await DBOS.startWorkflow(regCountRunsWorkflow)();
      await expect(handle.getResult()).resolves.toBe(1);
      expect(functionRuns).toBe(1);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.[0].error).toBeNull();
    } finally {
      await DBOS.shutdown();
    }
  }, 30000);
});
