import { Client } from 'pg';
import { DBMigration, getCurrentSysDBVersion, runSysMigrationsPg } from '../src/sysdb_migrations/migration_runner';
import { allMigrations, SHARED_MIGRATION_BASE } from '../src/sysdb_migrations/internal/migrations';
import { generateDBOSTestConfig, describeUnlessSharded } from './helpers';

const TEST_SCHEMA = 'dbos_migration_test';

async function getClient(): Promise<Client> {
  const config = generateDBOSTestConfig();
  const client = new Client({ connectionString: config.systemDatabaseUrl });
  await client.connect();
  return client;
}

async function resetSchema(client: Client): Promise<void> {
  await client.query(`DROP SCHEMA IF EXISTS "${TEST_SCHEMA}" CASCADE`);
}

async function indexExists(client: Client, name: string): Promise<boolean> {
  const res = await client.query<{ exists: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM pg_indexes
       WHERE schemaname = $1 AND indexname = $2
     ) AS exists`,
    [TEST_SCHEMA, name],
  );
  return res.rows[0].exists;
}

async function tableExists(client: Client, name: string): Promise<boolean> {
  const res = await client.query<{ exists: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM pg_tables
       WHERE schemaname = $1 AND tablename = $2
     ) AS exists`,
    [TEST_SCHEMA, name],
  );
  return res.rows[0].exists;
}

/** A migration list whose only real work sits at `index`, with empty pads before it. */
function listWithMigrationAt(index: number, migration: DBMigration): DBMigration[] {
  const head: DBMigration[] = [
    { pg: [`CREATE SCHEMA IF NOT EXISTS "${TEST_SCHEMA}"`] },
    {
      pg: [
        `CREATE TABLE "${TEST_SCHEMA}"."dbos_migrations" ("version" bigint not null, constraint "dbos_migrations_pkey_t" primary key ("version"))`,
      ],
    },
  ];
  const pads: DBMigration[] = Array.from({ length: index - head.length - 1 }, () => ({ pg: [] }));
  return [...head, ...pads, migration];
}

async function indexDefinition(client: Client, name: string): Promise<string | undefined> {
  const res = await client.query<{ indexdef: string }>(
    `SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = $2`,
    [TEST_SCHEMA, name],
  );
  return res.rows[0]?.indexdef;
}

// Tests core's unsharded schema migrations, which a sharded system database replaces.
describeUnlessSharded('sysdb migration runner', () => {
  let client: Client;

  beforeAll(async () => {
    client = await getClient();
  });

  beforeEach(async () => {
    await resetSchema(client);
  });

  afterAll(async () => {
    await resetSchema(client);
    await client.end();
  });

  test('serializes concurrent migrations on independent PostgreSQL sessions', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });
    const peers = await Promise.all(Array.from({ length: 5 }, () => getClient()));
    try {
      const results = await Promise.allSettled(
        [client, ...peers].map((peer) => runSysMigrationsPg(peer, migrations, TEST_SCHEMA, { onWarn: () => {} })),
      );
      expect(results.filter((result) => result.status === 'rejected')).toEqual([]);
      const applied = results.flatMap((result) => (result.status === 'fulfilled' ? [result.value] : []));
      expect(applied.filter((result) => result.appliedCount > 0)).toHaveLength(1);
      expect(applied.every((result) => result.toVersion === migrations.length)).toBe(true);
      const versions = await client.query(`SELECT version FROM "${TEST_SCHEMA}"."dbos_migrations"`);
      expect(versions.rows).toEqual([{ version: String(migrations.length) }]);
    } finally {
      await Promise.all(peers.map((peer) => peer.end()));
    }
  });

  test('waits for the cross-SDK lock before migrating but not when already current', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });
    const peer = await getClient();
    // This is the advisory lock key used by the Python SDK, not a TS-specific lock.
    const lockId = 1234567890;
    try {
      await peer.query('SELECT pg_advisory_lock($1)', [lockId]);
      const pending = runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
      try {
        const result = await Promise.race([
          pending,
          new Promise((resolve) => setTimeout(() => resolve('waiting'), 200)),
        ]);
        expect(result).toBe('waiting');
        expect(await getCurrentSysDBVersion(peer, TEST_SCHEMA)).toBe(0);
      } finally {
        await peer.query('SELECT pg_advisory_unlock($1)', [lockId]);
        await pending;
      }
      expect(await getCurrentSysDBVersion(peer, TEST_SCHEMA)).toBe(migrations.length);

      await peer.query('SELECT pg_advisory_lock($1)', [lockId]);
      const current = runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
      try {
        const result = await Promise.race([
          current,
          new Promise((resolve) => setTimeout(() => resolve('waiting'), 1000)),
        ]);
        expect(result).toEqual({ fromVersion: migrations.length, toVersion: migrations.length, appliedCount: 0 });
      } finally {
        await peer.query('SELECT pg_advisory_unlock($1)', [lockId]);
        await current;
      }
    } finally {
      await peer.end();
    }
  });

  test('idempotent re-run of full migration list', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });

    const first = await runSysMigrationsPg(client, migrations, TEST_SCHEMA, {
      onWarn: () => {},
    });
    expect(first.fromVersion).toBe(0);
    expect(first.toVersion).toBe(migrations.length);
    expect(first.appliedCount).toBeGreaterThan(0);

    const second = await runSysMigrationsPg(client, migrations, TEST_SCHEMA, {
      onWarn: () => {},
    });
    expect(second.fromVersion).toBe(migrations.length);
    expect(second.toVersion).toBe(migrations.length);
    expect(second.appliedCount).toBe(0);

    expect(await indexDefinition(client, 'idx_application_versions_timestamp')).toContain('(version_timestamp DESC)');
    expect(await indexDefinition(client, 'idx_application_versions_owner_timestamp')).toContain(
      '(application_name, version_timestamp DESC)',
    );

    // The new partial indexes should exist; the broad indexes they replace should not.
    expect(await indexExists(client, 'idx_workflow_status_pending')).toBe(true);
    expect(await indexExists(client, 'idx_workflow_status_failed')).toBe(true);
    expect(await indexExists(client, 'idx_workflow_status_in_flight_v2')).toBe(true);
    expect(await indexExists(client, 'idx_workflow_status_rate_limited')).toBe(true);
    expect(await indexExists(client, 'uq_workflow_status_dedup_id')).toBe(true);
    expect(await indexExists(client, 'idx_workflow_status_partition_dequeue_v3')).toBe(true);
    // v3 must carry the workflow_uuid tiebreaker, which is what keeps the batched head probe index-provided.
    expect(await indexDefinition(client, 'idx_workflow_status_partition_dequeue_v3')).toContain(
      'priority, created_at, workflow_uuid) INCLUDE (application_name)',
    );
    expect(await indexDefinition(client, 'idx_workflow_status_in_flight_v2')).toContain(
      'priority, created_at) INCLUDE (application_name)',
    );
    expect(await indexExists(client, 'idx_operation_outputs_completed_at_function_name_v2')).toBe(true);
    expect(await indexDefinition(client, 'idx_operation_outputs_completed_at_function_name_v2')).toContain(
      'completed_at_epoch_ms, function_name) INCLUDE (application_name)',
    );

    expect(await indexExists(client, 'workflow_status_status_index')).toBe(false);
    expect(await indexExists(client, 'workflow_status_executor_id_index')).toBe(false);
    expect(await indexExists(client, 'idx_workflow_status_queue_status_started')).toBe(false);
    // Superseded indexes must be gone.
    expect(await indexExists(client, 'idx_workflow_status_partition_dequeue')).toBe(false);
    expect(await indexExists(client, 'idx_workflow_status_partition_dequeue_v2')).toBe(false);
    expect(await indexExists(client, 'idx_workflow_status_in_flight')).toBe(false);
    expect(await indexExists(client, 'idx_operation_outputs_completed_at_function_name')).toBe(false);

    // The duplicate notifications index is dropped; the one it duplicated stays.
    expect(await indexExists(client, 'idx_notifications')).toBe(false);
    expect(await indexExists(client, 'idx_workflow_topic')).toBe(true);
    expect(await tableExists(client, 'event_dispatch_kv')).toBe(true);
  });

  test('upgrades existing application versions without retiming or deleting them', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });
    const beforeIndexes = migrations.findIndex(
      (migration) => migration.name === '124_application_versions_timestamp_index',
    );
    expect(beforeIndexes).toBeGreaterThan(0);
    await runSysMigrationsPg(client, migrations.slice(0, beforeIndexes), TEST_SCHEMA, { onWarn: () => {} });
    await client.query(`
      INSERT INTO "${TEST_SCHEMA}".application_versions
        (version_id, version_name, version_timestamp, created_at, application_name)
      VALUES ('old', 'old', 200, 100, 'ours'), ('latest', 'latest', 300, 150, NULL)
    `);
    const before = await client.query(`SELECT * FROM "${TEST_SCHEMA}".application_versions ORDER BY version_id`);
    const result = await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
    expect(result.appliedCount).toBe(migrations.length - beforeIndexes);
    expect(await indexExists(client, 'idx_application_versions_timestamp')).toBe(true);
    expect(await indexExists(client, 'idx_workflow_status_suspended')).toBe(true);
    expect(await tableExists(client, 'external_objects')).toBe(true);
    expect(await indexExists(client, 'idx_application_versions_owner_timestamp')).toBe(true);
    const after = await client.query(`SELECT * FROM "${TEST_SCHEMA}".application_versions ORDER BY version_id`);
    expect(after.rows).toEqual(before.rows);
    const rerun = await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
    expect(rerun.appliedCount).toBe(0);
  });

  // application_name stays nullable everywhere (NULL is what SDKs predating it write); addressing names stay globally unique.
  test('shared migrations add nullable application_name and the ownership keys', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });
    await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });

    const tables = ['workflow_status', 'queues', 'workflow_schedules', 'application_versions', 'operation_outputs'];
    for (const table of tables) {
      const res = await client.query<{ data_type: string; is_nullable: string }>(
        `SELECT data_type, is_nullable FROM information_schema.columns
          WHERE table_schema = $1 AND table_name = $2 AND column_name = 'application_name'`,
        [TEST_SCHEMA, table],
      );
      expect(res.rows[0]).toEqual({ data_type: 'text', is_nullable: 'YES' });
    }

    // Names stay global addresses; version_name only until the contract migration, whose replacement key 106 carries.
    for (const index of [
      'uq_workflow_status_dedup_id',
      'queues_name_key',
      'workflow_schedules_schedule_name_key',
      'application_versions_version_name_key',
      'uq_application_versions_owner_version',
      'uq_application_versions_unclaimed_version',
    ]) {
      expect(await indexExists(client, index)).toBe(true);
    }

    // enqueue_workflow gained trailing application_name, then object_name and object_id, parameters.
    const fn = await client.query<{ args: string }>(
      `SELECT pg_get_function_identity_arguments(p.oid) AS args
         FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = $1 AND p.proname = 'enqueue_workflow'`,
      [TEST_SCHEMA],
    );
    expect(fn.rows).toHaveLength(1);
    expect(fn.rows[0].args.endsWith('text')).toBe(true);
    expect(fn.rows[0].args.split(',').length).toBe(19);
  });

  // Long-abandoned tables; dropping them leaves the schema identical to every other SDK's at the shared base.
  test('the consolidated tables are gone, on a fresh database and on an upgrade', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });
    const gone = ['workflow_inputs', 'workflow_queue', 'scheduler_state'];
    const survivingTables = async () => {
      const res = await client.query<{ tablename: string }>(
        `SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = ANY($2)`,
        [TEST_SCHEMA, gone],
      );
      return res.rows.map((r) => r.tablename);
    };

    // A fresh database never ends up with them.
    await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
    expect(await survivingTables()).toEqual([]);

    // An upgrade from a database that predates the drop removes them, sparing real data.
    await resetSchema(client);
    const beforeDrop = migrations.slice(0, 69);
    await runSysMigrationsPg(client, beforeDrop, TEST_SCHEMA, { onWarn: () => {} });
    expect((await survivingTables()).sort()).toEqual([...gone].sort());
    await client.query(
      `INSERT INTO "${TEST_SCHEMA}".workflow_status (workflow_uuid, status, name, executor_id, application_id, created_at, updated_at, recovery_attempts, priority)
       VALUES ('kept-wf', 'SUCCESS', 'keptWorkflow', 'local', '', 1, 1, 0, 0)`,
    );

    await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
    expect(await survivingTables()).toEqual([]);
    const kept = await client.query<{ workflow_uuid: string }>(
      `SELECT workflow_uuid FROM "${TEST_SCHEMA}".workflow_status`,
    );
    expect(kept.rows.map((r) => r.workflow_uuid)).toEqual(['kept-wf']);
  });

  // Renumbering onto the shared base leaves long runs of empty migrations.
  test('padding to the shared base still lands on the true migration count', async () => {
    const migrations = allMigrations(TEST_SCHEMA, { useListenNotify: false });
    expect(migrations.length).toBeGreaterThan(SHARED_MIGRATION_BASE);
    expect(migrations.filter((m) => (m.pg ?? []).length === 0).length).toBeGreaterThan(0);

    const result = await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });
    expect(result.toVersion).toBe(migrations.length);
    expect(await getCurrentSysDBVersion(client, TEST_SCHEMA)).toBe(migrations.length);
  });

  // A peer sharing the database must never observe a shared migration half-applied (105 replaces a function in place).
  test('a failing shared migration rolls back whole, and its version with it', async () => {
    const failing = listWithMigrationAt(SHARED_MIGRATION_BASE, {
      pg: [`CREATE TABLE "${TEST_SCHEMA}"."t_shared" (id int)`, `SELECT 1/0`],
    });

    await expect(runSysMigrationsPg(client, failing, TEST_SCHEMA, { onWarn: () => {} })).rejects.toBeDefined();
    expect(await tableExists(client, 't_shared')).toBe(false);
    expect(await getCurrentSysDBVersion(client, TEST_SCHEMA)).toBe(2);

    // The failed migration must not strand the session-level lock on a live client.
    const peer = await getClient();
    try {
      const lock = await peer.query<{ locked: boolean }>('SELECT pg_try_advisory_lock($1) AS locked', [1234567890]);
      expect(lock.rows[0].locked).toBe(true);
    } finally {
      await peer.end();
    }
  });

  // No "already applied" tolerance above the base: every SDK must reach the same verdict on a shared migration.
  test('a shared migration does not tolerate an already-applied statement', async () => {
    const duplicated = listWithMigrationAt(SHARED_MIGRATION_BASE, {
      pg: [`CREATE TABLE "${TEST_SCHEMA}"."t_ok" (id int)`, `CREATE TABLE "${TEST_SCHEMA}"."t_ok" (id int)`],
    });

    await expect(runSysMigrationsPg(client, duplicated, TEST_SCHEMA, { onWarn: () => {} })).rejects.toBeDefined();
    expect(await tableExists(client, 't_ok')).toBe(false);
    expect(await getCurrentSysDBVersion(client, TEST_SCHEMA)).toBe(2);
  });

  // The guarantee starts exactly at the shared base; below it the statement-at-a-time behaviour is unchanged.
  test('a failing migration below the shared base still applies its earlier statements', async () => {
    const failing = listWithMigrationAt(3, {
      pg: [`CREATE TABLE "${TEST_SCHEMA}"."t_legacy" (id int)`, `SELECT 1/0`],
    });

    await expect(runSysMigrationsPg(client, failing, TEST_SCHEMA, { onWarn: () => {} })).rejects.toBeDefined();
    expect(await tableExists(client, 't_legacy')).toBe(true);
  });

  test('per-version bump on partial failure resumes on retry', async () => {
    const baseSchema: ReadonlyArray<DBMigration> = [
      { pg: [`CREATE SCHEMA IF NOT EXISTS "${TEST_SCHEMA}"`] },
      {
        pg: [
          `CREATE TABLE "${TEST_SCHEMA}"."dbos_migrations" ("version" bigint not null, constraint "dbos_migrations_pkey_t" primary key ("version"))`,
        ],
      },
      { pg: [`CREATE TABLE "${TEST_SCHEMA}"."t1" (id int)`] },
    ];

    const failing: ReadonlyArray<DBMigration> = [
      ...baseSchema,
      { pg: [`SELECT 1/0`] }, // version 4 — fails at runtime
      { pg: [`CREATE TABLE "${TEST_SCHEMA}"."t2" (id int)`] }, // version 5 — never reached
    ];

    await expect(runSysMigrationsPg(client, failing, TEST_SCHEMA, { onWarn: () => {} })).rejects.toBeDefined();

    expect(await getCurrentSysDBVersion(client, TEST_SCHEMA)).toBe(3);

    const fixed: ReadonlyArray<DBMigration> = [
      ...baseSchema,
      { pg: [`SELECT 1`] },
      { pg: [`CREATE TABLE "${TEST_SCHEMA}"."t2" (id int)`] },
    ];

    const result = await runSysMigrationsPg(client, fixed, TEST_SCHEMA, {
      onWarn: () => {},
    });
    expect(result.fromVersion).toBe(3);
    expect(result.toVersion).toBe(5);
    expect(result.appliedCount).toBe(2);
  });

  test('cleans up invalid indexes left by an interrupted CONCURRENTLY build', async () => {
    await client.query(`CREATE SCHEMA "${TEST_SCHEMA}"`);
    await client.query(
      `CREATE TABLE "${TEST_SCHEMA}"."dbos_migrations" ("version" bigint not null, constraint "dbos_migrations_pkey_invalid" primary key ("version"))`,
    );
    await client.query(`CREATE TABLE "${TEST_SCHEMA}"."tgt" (id int)`);
    await client.query(`CREATE INDEX "tgt_invalid_idx" ON "${TEST_SCHEMA}"."tgt" (id)`);
    await client.query(
      `UPDATE pg_index SET indisvalid = false WHERE indexrelid = ('"${TEST_SCHEMA}"."tgt_invalid_idx"')::regclass`,
    );

    expect(await indexExists(client, 'tgt_invalid_idx')).toBe(true);

    const migrations: ReadonlyArray<DBMigration> = [
      { pg: [`SELECT 1`] }, // bumps to v1 (the schema/table already exist)
      { online: true, pg: [`CREATE INDEX CONCURRENTLY IF NOT EXISTS "tgt_good_idx" ON "${TEST_SCHEMA}"."tgt" (id)`] },
    ];

    await runSysMigrationsPg(client, migrations, TEST_SCHEMA, { onWarn: () => {} });

    expect(await indexExists(client, 'tgt_invalid_idx')).toBe(false);
    expect(await indexExists(client, 'tgt_good_idx')).toBe(true);
  });
});
