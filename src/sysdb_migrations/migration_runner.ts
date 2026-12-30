import type { ClientBase } from 'pg';
import { DBOSInitializationError } from '../error';
import { sleepms } from '../utils';

/**
 * From this index on, every SDK defines the same migration at the same index and runs it
 * in one transaction, so a peer in another language never observes it half-applied.
 */
export const SHARED_MIGRATION_BASE = 100;

export type DBMigration = {
  name?: string;
  pg?: ReadonlyArray<string>;
  /**
   * If true, the migration is executed without wrapping it in any helper that
   * suppresses errors, and its statements must be safe to run outside a
   * transaction (e.g. `CREATE INDEX CONCURRENTLY`). The runner also cleans up
   * indexes left INVALID by a previously interrupted CONCURRENTLY build before
   * running the migration.
   */
  online?: boolean;
};

/** Get the current DB version, or 0 if table is missing/empty. */
export async function getCurrentSysDBVersion(client: ClientBase, schemaName: string = 'dbos'): Promise<number> {
  // Does table exist?
  const regRes = await client.query<{ table_name: string | null }>(
    "SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'dbos_migrations'",
    [schemaName],
  );
  if (!regRes.rows[0]?.table_name) return 0;

  const verRes = await client.query<{ version: string | number }>(
    `select version from "${schemaName}"."dbos_migrations" order by version desc limit 1`,
  );
  if (verRes.rowCount === 0) return 0;

  const n = Number(verRes.rows[0].version);
  return Number.isFinite(n) ? n : 0;
}

export type PgMigratorOptions = {
  onWarn?: (msg: string, err?: unknown) => void;
  isCockroach?: boolean;
};

const IGNORABLE_CODES = new Set<string>([
  // Relation / object already exists
  '42P07', // duplicate_table
  '42710', // duplicate_object (e.g., index)
  '42701', // duplicate_column
  '42P06', // duplicate_schema
  // Uniqueness (e.g., insert seed rows twice)
  '23505', // unique_violation
]);

type PgErrorLike = { code?: string; message?: string };
function isPgErrorLike(x: unknown): x is PgErrorLike {
  return typeof x === 'object' && x !== null && ('code' in x || 'message' in x);
}

function isDDLAlreadyAppliedPgError(err: unknown): boolean {
  if (!isPgErrorLike(err)) return false;
  if (err.code && IGNORABLE_CODES.has(err.code)) return true;
  const msg = err.message ?? '';
  // Fallback on message matching (best-effort)
  return /already exists/i.test(msg) || /duplicate/i.test(msg) || /multiple.*?not allowed/i.test(msg);
}

/** Run a list of statements, ignoring “already applied” errors. */
async function runStatementsIgnoring(
  client: ClientBase,
  stmts: ReadonlyArray<string>,
  warn: (m: string, e?: unknown) => void,
): Promise<void> {
  for (const s of stmts) {
    try {
      await client.query(s, []);
    } catch (err) {
      if (isDDLAlreadyAppliedPgError(err)) {
        warn(`Ignoring migration error; migration was likely already applied.  Occurred while executing: ${s}`, err);
        continue;
      }
      throw err;
    }
  }
}

/**
 * Run a migration's statements and record its version in one transaction, with no "already applied"
 * tolerance: every SDK must reach the same verdict, so a failure halts with the version un-advanced.
 */
async function runStatementsTransactionally(
  client: ClientBase,
  stmts: ReadonlyArray<string>,
  schemaName: string,
  version: number,
): Promise<void> {
  await client.query('BEGIN');
  try {
    for (const s of stmts) {
      await client.query(s, []);
    }
    // Recorded inside the transaction, so an interrupt cannot leave the migration applied but unrecorded.
    await bumpMigrationVersion(client, schemaName, version);
    await client.query('COMMIT');
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // Preserve the original failure; the rollback only matters if the connection survived.
    }
    throw err;
  }
}

/**
 * Drop indexes left INVALID by a prior interrupted `CREATE INDEX CONCURRENTLY`.
 * Postgres marks such indexes invalid; they continue to consume write overhead
 * without serving reads, so the next online migration cannot succeed by simply
 * re-running `IF NOT EXISTS` (the name is taken).
 */
async function cleanupInvalidIndexes(client: ClientBase, schemaName: string, warn: (m: string) => void): Promise<void> {
  const res = await client.query<{ relname: string }>(
    `SELECT i.relname
       FROM pg_index ix
       JOIN pg_class i ON i.oid = ix.indexrelid
       JOIN pg_class t ON t.oid = ix.indrelid
       JOIN pg_namespace n ON n.oid = t.relnamespace
      WHERE NOT ix.indisvalid AND n.nspname = $1`,
    [schemaName],
  );
  for (const row of res.rows) {
    warn(`Dropping invalid index "${schemaName}"."${row.relname}" left by a prior failed migration`);
    await client.query(`DROP INDEX CONCURRENTLY IF EXISTS "${schemaName}"."${row.relname}"`);
  }
}

async function bumpMigrationVersion(client: ClientBase, schemaName: string, version: number): Promise<void> {
  // The earliest migrations create the schema and the dbos_migrations table itself,
  // so the table is not available to update on the very first iterations of a fresh DB.
  const reg = await client.query<{ table_name: string | null }>(
    "SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'dbos_migrations'",
    [schemaName],
  );
  if (!reg.rows[0]?.table_name) return;

  const updateRes = await client.query(`UPDATE "${schemaName}"."dbos_migrations" SET "version" = $1`, [version]);
  if (updateRes.rowCount === 0) {
    await client.query(`INSERT INTO "${schemaName}"."dbos_migrations" ("version") VALUES ($1)`, [version]);
  }
}

// Use the same database-wide lock as the Python and Java SDKs. A session lock is
// required because online migrations run outside transactions.
const MIGRATION_LOCK_ID = 1234567890;
const MIGRATION_LOCK_TIMEOUT_MS = 30_000;

async function acquireMigrationLock(client: ClientBase): Promise<void> {
  const deadline = performance.now() + MIGRATION_LOCK_TIMEOUT_MS;
  while (true) {
    const result = await client.query<{ locked: boolean }>('SELECT pg_try_advisory_lock($1) AS locked', [
      MIGRATION_LOCK_ID,
    ]);
    if (result.rows[0].locked) return;
    const remaining = deadline - performance.now();
    if (remaining <= 0) {
      throw new DBOSInitializationError(
        'Could not acquire migration advisory lock within 30s. Another process may be migrating the system database; retry once it finishes.',
      );
    }
    await sleepms(Math.min(1000, remaining));
  }
}

/**
 * Apply all migrations greater than the current DB version.
 * - Reads current version (0 if table missing/empty)
 * - Applies migrations in order
 * - After each migration, persists `dbos_migrations.version` so partial
 *   progress is recorded
 * - Changes nothing if current version > max known (likely newer software running concurrently)
 */
export async function runSysMigrationsPg(
  client: ClientBase,
  allMigrations: ReadonlyArray<DBMigration>,
  schemaName: string = 'dbos',
  opts: PgMigratorOptions = {},
): Promise<{
  fromVersion: number;
  toVersion: number;
  appliedCount: number;
}> {
  const { onWarn = (m) => console.info(m), isCockroach = false } = opts;

  const current = await getCurrentSysDBVersion(client, schemaName);
  const maxKnown = allMigrations.length;

  if (current >= maxKnown) {
    return { fromVersion: current, toVersion: current, appliedCount: 0 };
  }

  if (isCockroach) {
    return applyMigrations(client, allMigrations, schemaName, current, onWarn, isCockroach);
  }

  await acquireMigrationLock(client);
  try {
    // Another process may have advanced the version while this session waited.
    const lockedVersion = await getCurrentSysDBVersion(client, schemaName);
    return await applyMigrations(client, allMigrations, schemaName, lockedVersion, onWarn, isCockroach);
  } finally {
    await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_ID]);
  }
}

async function applyMigrations(
  client: ClientBase,
  allMigrations: ReadonlyArray<DBMigration>,
  schemaName: string,
  current: number,
  onWarn: NonNullable<PgMigratorOptions['onWarn']>,
  isCockroach: boolean,
): Promise<{ fromVersion: number; toVersion: number; appliedCount: number }> {
  const maxKnown = allMigrations.length;
  let applied = 0;
  let lastAppliedVersion = current;
  let loggedInfo = false;

  // Apply needed migrations in order
  for (let i = 0; i < allMigrations.length; i++) {
    const m = allMigrations[i];
    const v = i + 1;
    if (v <= current) {
      continue;
    }

    // Renumbering onto the shared base leaves long runs of empty migrations; skip them without a round trip.
    const stmts = m.pg ?? [];
    if (stmts.length === 0) {
      continue;
    }

    if (!loggedInfo) {
      onWarn(`Running DBOS system database migrations...`);
      loggedInfo = true;
    }

    const warnWithCause = (msg: string, e?: unknown) =>
      onWarn(`${msg}${e ? `\n  → ${String((e as { message?: string }).message ?? '')}` : ''}`);

    // Run migrations in autocommit
    if (m.online && !isCockroach) {
      // Drop any indexes left INVALID by a prior interrupted run before
      // attempting the next CONCURRENTLY statement.
      await cleanupInvalidIndexes(client, schemaName, (msg) => onWarn(msg));
      for (const s of stmts) {
        await client.query(s, []);
      }
      await bumpMigrationVersion(client, schemaName, v);
    } else if (v >= SHARED_MIGRATION_BASE) {
      // Shared migrations commit all-or-nothing: a peer must never find the function 105 replaces missing mid-migration.
      await runStatementsTransactionally(client, stmts, schemaName, v);
    } else {
      await runStatementsIgnoring(client, stmts, warnWithCause);
      await bumpMigrationVersion(client, schemaName, v);
    }
    applied++;
    lastAppliedVersion = v;
  }

  // Empty migrations at the end still count as applied, so record them in one write.
  if (maxKnown > lastAppliedVersion) {
    await bumpMigrationVersion(client, schemaName, maxKnown);
    lastAppliedVersion = maxKnown;
  }

  return { fromVersion: current, toVersion: lastAppliedVersion, appliedCount: applied };
}
