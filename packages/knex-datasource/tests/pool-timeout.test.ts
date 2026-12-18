import { DBOS } from '@dbos-inc/dbos-sdk';
import { Client } from 'pg';
import { KnexDataSource } from '..';
import { dropDB, ensureDB } from './test-helpers';

const config = {
  client: 'pg',
  connection: { user: 'postgres', database: 'knex_ds_test_pool_timeout' },
  pool: { min: 0, max: 1 },
  acquireConnectionTimeout: 100,
};
const dataSource = new KnexDataSource('pool-timeout-test', config);

// Long enough for a transaction waiting on the full pool to time out at least once.
const holdMS = 500;

async function returnDone() {
  return Promise.resolve('done');
}

const regReturnDone = dataSource.registerTransaction(returnDone);

async function poolTimeoutWorkflow() {
  return await regReturnDone();
}

const regPoolTimeoutWorkflow = DBOS.registerWorkflow(poolTimeoutWorkflow);

// Start `run` while another transaction holds the pool's only connection, and release it after `holdMS`.
async function withPoolHeld<T>(run: () => Promise<T>): Promise<T> {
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
  try {
    // A holder that fails before holding the connection reports its own error.
    await Promise.race([held, holder]);
    const result = run();
    result.catch(() => {});
    await new Promise((resolve) => setTimeout(resolve, holdMS));
    release();
    await holder;
    return await result;
  } finally {
    // A failure before the release must not leave the connection held through shutdown.
    release();
    await holder.catch(() => {});
  }
}

describe('KnexDataSource pool timeout', () => {
  let retryWarnings: jest.SpyInstance | undefined;

  beforeAll(async () => {
    const admin = new Client({ user: config.connection.user, database: 'postgres' });
    await admin.connect();
    try {
      await dropDB(admin, 'knex_pool_timeout_test_dbos_sys', true);
      await dropDB(admin, config.connection.database, true);
      await ensureDB(admin, config.connection.database);
    } finally {
      await admin.end();
    }
  });

  beforeEach(async () => {
    DBOS.setConfig({ name: 'knex-pool-timeout-test' });
    await DBOS.launch();
    retryWarnings = jest.spyOn(DBOS.logger, 'warn');
  });

  afterEach(async () => {
    retryWarnings?.mockRestore();
    retryWarnings = undefined;
    await DBOS.shutdown();
  });

  const retried = () =>
    !!retryWarnings?.mock.calls.some((args: unknown[]) => String(args[0]).includes('transient database error'));

  test('retries a workflow transaction whose checkpoint lookup times out on a full pool', async () => {
    const handle = await withPoolHeld(() => DBOS.startWorkflow(regPoolTimeoutWorkflow)());
    await expect(handle.getResult()).resolves.toBe('done');
    expect(retried()).toBe(true);
    const steps = await DBOS.listWorkflowSteps(handle.workflowID);
    expect(steps?.[0].error).toBeNull();
  }, 30000);

  // Outside a workflow there is no checkpoint lookup, so the transaction's own start meets the full pool.
  test('retries a transaction that times out starting on a full pool', async () => {
    await expect(withPoolHeld(() => regReturnDone())).resolves.toBe('done');
    expect(retried()).toBe(true);
  }, 30000);
});
