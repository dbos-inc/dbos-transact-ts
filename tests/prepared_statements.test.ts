import { PoolClient } from 'pg';
import { DBOS } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import { retriablePostgresException, SystemDatabase } from '../src/system_database';
import { describeUnlessSharded, generateDBOSTestConfig, setUpDBOSTestSysDb } from './helpers';

const step = DBOS.registerStep(async (n: number) => Promise.resolve(n * 2), { name: 'prepared_step' });
const workflow = DBOS.registerWorkflow(
  async (n: number) => {
    let total = 0;
    for (let i = 0; i < 3; i++) total += await step(n + i);
    return total;
  },
  { name: 'prepared_workflow' },
);

function sysdb(): SystemDatabase {
  return DBOSExecutor.globalInstance!.systemDatabase;
}

async function preparedNames(client: PoolClient): Promise<string[]> {
  const { rows } = await client.query<{ name: string }>(
    "SELECT name FROM pg_prepared_statements WHERE name LIKE 'dbos\\_%' ORDER BY name",
  );
  return rows.map((r) => r.name);
}

// Prepared statements are per server session, which a sharding router does not map one to one.
describeUnlessSharded('prepared-statements', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('hot-path statements are prepared once per connection', async () => {
    DBOS.setConfig(config);
    await DBOS.launch();
    expect(sysdb().usePreparedStatements).toBe(true);
    // Every statement the system pool's connections run, as each call names it.
    const proto = (sysdb().pool as unknown as { Client: { prototype: { query: (...args: unknown[]) => unknown } } })
      .Client.prototype;
    const issued: { name?: string; text: string }[] = [];
    const original = proto.query;
    proto.query = function (this: unknown, ...args: unknown[]) {
      const config = args[0];
      if (typeof config === 'string') issued.push({ text: config });
      else if (typeof config === 'object' && config !== null && 'text' in config) {
        issued.push(config as { name?: string; text: string });
      }
      return original.apply(this, args);
    };
    try {
      for (let i = 0; i < 8; i++) {
        await expect(DBOS.startWorkflow(workflow)(i).then((h) => h.getResult())).resolves.toBe(6 * i + 6);
      }
    } finally {
      proto.query = original;
    }
    const hotPath = {
      statusInsert: /^INSERT INTO "dbos"\.workflow_status /,
      inputInsert: /^INSERT INTO "dbos"\.workflow_input /,
      replayRead: /^SELECT ws\.status, oo\.output/,
      checkpoint: /^INSERT INTO "dbos"\.operation_outputs/,
      completion: /^WITH updated AS/,
    };
    for (const [statement, shape] of Object.entries(hotPath)) {
      const calls = issued.filter((q) => shape.test(q.text.trim()));
      // Named with the statement, so a failure says which one ran unprepared or not at all.
      expect({
        statement,
        ran: calls.length > 0,
        unnamed: calls.filter((q) => !q.name?.startsWith('dbos_')).length,
      }).toEqual({ statement, ran: true, unnamed: 0 });
    }
    const client = await sysdb().pool.connect();
    try {
      await sysdb().queryPrepared(client, 'SELECT $1::int4 AS v', [1]);
      const name = (await preparedNames(client)).find((n) => n.startsWith('dbos_'));
      expect(name).toBeDefined();
      // The same text reuses its statement.
      const { rows } = await sysdb().queryPrepared<{ v: number }>(client, 'SELECT $1::int4 AS v', [2]);
      expect(rows[0].v).toBe(2);
      expect(await preparedNames(client)).toContain(name);
    } finally {
      client.release();
    }
  });

  test('a lost prepared statement turns them off, and the rerun succeeds', async () => {
    DBOS.setConfig(config);
    await DBOS.launch();
    const text = 'SELECT $1::int4 AS v';
    const client = await sysdb().pool.connect();
    try {
      await sysdb().queryPrepared(client, text, [1]);
      // What a pooler that hands the session another server connection looks like.
      await client.query('DEALLOCATE ALL');
      const lost = await sysdb()
        .queryPrepared(client, text, [2])
        .then(
          () => undefined,
          (e: unknown) => e,
        );
      expect((lost as { code?: string }).code).toBe('26000');
      expect(retriablePostgresException(lost)).toBe(true);
      expect(sysdb().usePreparedStatements).toBe(false);
      const { rows } = await sysdb().queryPrepared<{ v: number }>(client, text, [3]);
      expect(rows[0].v).toBe(3);
      expect(await preparedNames(client)).toEqual([]);
    } finally {
      client.release();
    }
    await expect(DBOS.startWorkflow(workflow)(1).then((h) => h.getResult())).resolves.toBe(12);
  });

  test('systemDatabasePreparedStatements: false runs them unprepared', async () => {
    DBOS.setConfig({ ...config, systemDatabasePreparedStatements: false });
    await DBOS.launch();
    expect(sysdb().usePreparedStatements).toBe(false);
    await expect(DBOS.startWorkflow(workflow)(1).then((h) => h.getResult())).resolves.toBe(12);
    const client = await sysdb().pool.connect();
    try {
      await sysdb().queryPrepared(client, 'SELECT $1::int4 AS v', [1]);
      expect(await preparedNames(client)).toEqual([]);
    } finally {
      client.release();
    }
  });
});
