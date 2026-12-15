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

async function returnDone() {
  return Promise.resolve('done');
}

const regReturnDone = dataSource.registerTransaction(returnDone);

async function poolTimeoutWorkflow() {
  return await regReturnDone();
}

const regPoolTimeoutWorkflow = DBOS.registerWorkflow(poolTimeoutWorkflow);

describe('PrismaDataSource pool timeout', () => {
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

  test('retries a transaction that times out waiting for a pooled connection', async () => {
    DBOS.setConfig({ name: 'prisma-pool-timeout-test' });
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
      await new Promise((resolve) => setTimeout(resolve, 2500));
      release();
      await holder;

      await expect(handle.getResult()).resolves.toBe('done');
      expect(warn.mock.calls.some((args) => String(args[0]).includes('transient database error'))).toBe(true);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.[0].error).toBeNull();
    } finally {
      warn.mockRestore();
      await DBOS.shutdown();
      await prisma.$disconnect();
    }
  });
});
