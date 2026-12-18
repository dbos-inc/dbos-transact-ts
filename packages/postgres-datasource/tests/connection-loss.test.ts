import { DBOS } from '@dbos-inc/dbos-sdk';
import { Client } from 'pg';
import { PostgresDataSource } from '..';
import { dropDB, ensureDB } from './test-helpers';

const config = { user: 'postgres', database: 'pg_ds_test_connection_loss' };
const dataSource = new PostgresDataSource('connection-loss-test', config);

let admin: Client;

// Ends this transaction's backend the way a Postgres restart or failover would.
async function terminateOwnBackend() {
  const [{ pid }] = await dataSource.client<{ pid: number }[]>`SELECT pg_backend_pid() AS pid`;
  await admin.query('SELECT pg_terminate_backend($1)', [pid]);
}

let failingQueryAttempts = 0;

// The first attempt's own query fails on the lost connection, so the function has finished when the transaction fails.
async function queryAfterConnectionLoss() {
  if (++failingQueryAttempts === 1) {
    await terminateOwnBackend();
    await dataSource.client`SELECT 1`;
  }
  return failingQueryAttempts;
}

const regQueryAfterConnectionLoss = dataSource.registerTransaction(queryAfterConnectionLoss);
const regQueryAfterConnectionLossWorkflow = DBOS.registerWorkflow(async () => regQueryAfterConnectionLoss(), {
  name: 'queryAfterConnectionLossWorkflow',
});

let runningAttempts = 0;

// The first attempt is still running, waiting on something else, when its connection drops.
async function waitAcrossConnectionLoss() {
  if (++runningAttempts === 1) {
    await terminateOwnBackend();
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  return runningAttempts;
}

const regWaitAcrossConnectionLoss = dataSource.registerTransaction(waitAcrossConnectionLoss);
const regWaitAcrossConnectionLossWorkflow = DBOS.registerWorkflow(async () => regWaitAcrossConnectionLoss(), {
  name: 'waitAcrossConnectionLossWorkflow',
});

describe('PostgresDataSource connection loss', () => {
  beforeAll(async () => {
    admin = new Client({ ...config, database: 'postgres' });
    await admin.connect();
    await dropDB(admin, 'pg_connection_loss_test_dbos_sys', true);
    await dropDB(admin, config.database, true);
    await ensureDB(admin, config.database);
  });

  afterAll(async () => {
    await admin.end();
  });

  test('retries a transaction whose function failed on a lost connection', async () => {
    DBOS.setConfig({ name: 'pg-connection-loss-test' });
    await DBOS.launch();
    try {
      const handle = await DBOS.startWorkflow(regQueryAfterConnectionLossWorkflow)();
      await expect(handle.getResult()).resolves.toBe(2);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.[0].error).toBeNull();
    } finally {
      await DBOS.shutdown();
    }
  }, 30000);

  // postgres.js fails the transaction while its function still runs, so a retry could overlap that function.
  test('records a connection lost while the function still runs', async () => {
    DBOS.setConfig({ name: 'pg-connection-loss-test' });
    await DBOS.launch();
    try {
      const handle = await DBOS.startWorkflow(regWaitAcrossConnectionLossWorkflow)();
      await expect(handle.getResult()).rejects.toThrow();
      expect(runningAttempts).toBe(1);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.[0].error).not.toBeNull();
    } finally {
      await DBOS.shutdown();
    }
  }, 30000);
});
