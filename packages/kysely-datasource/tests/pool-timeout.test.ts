import { DBOS } from '@dbos-inc/dbos-sdk';
import { Client } from 'pg';
import { KyselyDataSource } from '..';
import { Database, dropDB, ensureDB } from './test-helpers';

const config = { user: 'postgres', database: 'kysely_ds_test_pool_timeout', max: 1, connectionTimeoutMillis: 100 };
const dataSource = new KyselyDataSource<Database>('pool-timeout-test', config);

async function returnDone() {
  return Promise.resolve('done');
}

const regReturnDone = dataSource.registerTransaction(returnDone);

async function poolTimeoutWorkflow() {
  return await regReturnDone();
}

const regPoolTimeoutWorkflow = DBOS.registerWorkflow(poolTimeoutWorkflow);

describe('KyselyDataSource pool timeout', () => {
  beforeAll(async () => {
    const admin = new Client({ user: config.user, database: 'postgres' });
    await admin.connect();
    try {
      await dropDB(admin, 'kysely_pool_timeout_test_dbos_sys', true);
      await dropDB(admin, config.database, true);
      await ensureDB(admin, config.database);
    } finally {
      await admin.end();
    }
  });

  test('retries a transaction that times out waiting for a pooled connection', async () => {
    DBOS.setConfig({ name: 'kysely-pool-timeout-test' });
    await DBOS.launch();
    const warn = jest.spyOn(console, 'warn');
    try {
      // Hold the pool's only connection in a transaction of its own.
      let release!: () => void;
      const released = new Promise<void>((resolve) => (release = resolve));
      let holding!: () => void;
      const held = new Promise<void>((resolve) => (holding = resolve));
      const holder = dataSource.runTransaction(
        async () => {
          holding();
          await released;
        },
        { name: 'holdConnection' },
      );
      await held;

      const handle = await DBOS.startWorkflow(regPoolTimeoutWorkflow)();
      // Long enough for the workflow's transaction to time out on the full pool at least once.
      await new Promise((resolve) => setTimeout(resolve, 500));
      release();
      await holder;

      await expect(handle.getResult()).resolves.toBe('done');
      expect(warn.mock.calls.some((args) => String(args[0]).includes('transient database error'))).toBe(true);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.[0].error).toBeNull();
    } finally {
      warn.mockRestore();
      await DBOS.shutdown();
    }
  });
});
