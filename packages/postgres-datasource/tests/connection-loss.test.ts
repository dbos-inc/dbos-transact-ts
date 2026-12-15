import { DBOS } from '@dbos-inc/dbos-sdk';
import { Client } from 'pg';
import { PostgresDataSource } from '..';
import { dropDB, ensureDB } from './test-helpers';

const config = { user: 'postgres', database: 'pg_ds_test_connection_loss' };
const dataSource = new PostgresDataSource('connection-loss-test', config);

let admin: Client;
let terminateAttempts = 0;

// Loses the connection the way a Postgres restart or failover would: the backend serving this
// transaction goes away while the transaction still holds it.
async function terminateOwnBackend() {
  ++terminateAttempts;
  const [{ pid }] = await dataSource.client<{ pid: number }[]>`SELECT pg_backend_pid() AS pid`;
  await admin.query('SELECT pg_terminate_backend($1)', [pid]);
  await dataSource.client`SELECT 1`;
  return terminateAttempts;
}

const regTerminateOwnBackend = dataSource.registerTransaction(terminateOwnBackend);

async function terminatedWorkflow() {
  return await regTerminateOwnBackend();
}

const regTerminatedWorkflow = DBOS.registerWorkflow(terminatedWorkflow);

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

  // postgres.js may fail the transaction while its function still runs, so a retry could overlap that function.
  // Shutdown waits out the pending query the lost connection leaves behind before closing it.
  test('records a connection lost inside the transaction function, and still shuts down', async () => {
    DBOS.setConfig({ name: 'pg-connection-loss-test' });
    await DBOS.launch();
    try {
      const handle = await DBOS.startWorkflow(regTerminatedWorkflow)();
      await expect(handle.getResult()).rejects.toThrow();
      expect(terminateAttempts).toBe(1);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.[0].error).not.toBeNull();
    } finally {
      await DBOS.shutdown();
    }
  }, 30000);
});
