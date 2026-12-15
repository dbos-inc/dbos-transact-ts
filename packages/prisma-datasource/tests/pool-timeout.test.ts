import { DBOS } from '@dbos-inc/dbos-sdk';
import { Client } from 'pg';
import { PrismaClient } from '@prisma/client';
import { PrismaDataSource } from '..';
import { dropDB, ensureDB } from './test-helpers';

const config = { user: 'postgres', database: 'prisma_ds_test_pool_timeout' };
const password = encodeURIComponent(process.env['PGPASSWORD'] || 'dbos');
const host = `${process.env['PGHOST'] || 'localhost'}:${process.env['PGPORT'] || '5432'}`;

// One pooled connection, and a one-second wait for it.
const prisma = new PrismaClient({
  datasourceUrl: `postgresql://${config.user}:${password}@${host}/${config.database}?connection_limit=1&pool_timeout=1`,
});
const dataSource = new PrismaDataSource<PrismaClient>('pool-timeout-test', prisma);

// The same pool with a ten-second wait, so an interactive transaction hits its own two-second start limit first.
const slowPoolPrisma = new PrismaClient({
  datasourceUrl: `postgresql://${config.user}:${password}@${host}/${config.database}?connection_limit=1&pool_timeout=10`,
});
const slowPoolDataSource = new PrismaDataSource<PrismaClient>('slow-pool-timeout-test', slowPoolPrisma);

// Past both the pool's one-second wait and the interactive transaction's two-second start limit.
const holdMS = 2500;

async function returnDone() {
  return Promise.resolve('done');
}

const regReturnDone = dataSource.registerTransaction(returnDone);
const regSlowPoolReturnDone = slowPoolDataSource.registerTransaction(returnDone, { name: 'slowPoolReturnDone' });

async function poolTimeoutWorkflow() {
  return await regReturnDone();
}

const regPoolTimeoutWorkflow = DBOS.registerWorkflow(poolTimeoutWorkflow);

// Start `run` while another transaction holds the pool's only connection, and release it after `holdMS`.
async function withPoolHeld<T>(run: () => Promise<T>, ds: PrismaDataSource<PrismaClient> = dataSource): Promise<T> {
  let release!: () => void;
  const released = new Promise<void>((resolve) => (release = resolve));
  let holding!: () => void;
  const held = new Promise<void>((resolve) => (holding = resolve));
  const holder = ds.runTransaction(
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

describe('PrismaDataSource pool timeout', () => {
  let retryWarnings: jest.SpyInstance | undefined;

  beforeAll(async () => {
    const admin = new Client({ user: config.user, database: 'postgres' });
    await admin.connect();
    try {
      await dropDB(admin, 'prisma_pool_timeout_test_dbos_sys', true);
      await dropDB(admin, config.database, true);
      await ensureDB(admin, config.database);
    } finally {
      await admin.end();
    }
  });

  beforeEach(async () => {
    DBOS.setConfig({ name: 'prisma-pool-timeout-test' });
    await DBOS.launch();
    retryWarnings = jest.spyOn(DBOS.logger, 'warn');
  });

  afterEach(async () => {
    retryWarnings?.mockRestore();
    retryWarnings = undefined;
    await DBOS.shutdown();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    await slowPoolPrisma.$disconnect();
  });

  const retried = (detail = '') =>
    !!retryWarnings?.mock.calls.some(
      (args: unknown[]) => String(args[0]).includes('transient database error') && String(args[0]).includes(detail),
    );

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

  test('retries an interactive transaction that cannot start in time', async () => {
    await expect(withPoolHeld(() => regSlowPoolReturnDone(), slowPoolDataSource)).resolves.toBe('done');
    expect(retried('Unable to start a transaction')).toBe(true);
  }, 30000);
});
