import { currentOwnerXid, functionIDGetIncrement, getCurrentContextStore, runWithDataSourceContext } from './context';
import { DBOS } from './dbos';
import { DBOSExecutor, OperationType } from './dbos-executor';
import {
  ensureDBOSIsLaunched,
  FunctionName,
  getTransactionalDataSource,
  registerFunctionWrapper,
  registerTransactionalDataSource,
  wrapDBOSFunctionAndRegister,
} from './decorators';
import {
  DBOSError,
  DBOSInitializationError,
  DBOSInvalidWorkflowTransitionError,
  DBOSWorkflowCancelledError,
  DBOSWorkflowConflictError,
} from './error';
import {
  advisoryLockKey,
  isPgDatabaseError,
  messageLooksLikeLostPgConnection,
  messageLooksRetryable,
  nodeErrnoLooksRetryable,
  unwrapErrors,
} from './system_database';
import { dbRetryConfig, sleepms } from './utils';
import { errorStackWithCause } from './telemetry/logs';
import { runWithTrace, SpanStatusCode } from './telemetry/traces';
import type { Pool } from 'pg';
import { SuperJSON } from 'superjson';

/**
 * This interface is to be used for implementers of transactional data sources
 *   This is what gets registered for the transaction control framework
 */
export interface DataSourceTransactionHandler {
  readonly name: string;

  /**
   * Will be called by DBOS during launch.
   * This may be a no-op if the DS is initialized before telling DBOS about the DS at all.
   */
  initialize(): Promise<void>;

  /**
   * Will be called by DBOS during attempt at clean shutdown (generally in testing scenarios).
   */
  destroy(): Promise<void>;

  /**
   * Delete this data source's checkpoints for `workflowID` from `startStep` onwards.
   *
   * Used by rewind, which drops the workflow's history from that step, including datasources checkpoints,
   * and on workflow completion (from step 0), once the workflow's step checkpoints cover every transaction.
   *
   * When `beforeCommit` is given, run the delete in a transaction and await `beforeCommit` after
   * the delete but before committing; if it throws, roll back and rethrow. Completion passes one that
   * throws DBOSWorkflowConflictError once another execution owns the workflow, whose checkpoints
   * may be the new owner's only record of a transaction.
   */
  deleteCheckpoints?(workflowID: string, startStep: number, beforeCommit?: () => Promise<void>): Promise<void>;

  /**
   * Invoke a transaction function
   */
  invokeTransactionFunction<This, Args extends unknown[], Return>(
    config: unknown,
    target: This,
    func: (this: This, ...args: Args) => Promise<Return>,
    ...args: Args
  ): Promise<Return>;
}

/**
 * This is the suggested interface guideline for presenting to the end user, but not
 *   strictly required.
 */
export interface DBOSDataSource<Config extends { name?: string }> {
  readonly name: string;

  /**
   * Run the code transactionally within this data source
   *   Implementers should strongly type the config
   * @param callback - Function to run within a transactional context
   * @param name - Step name to show in the system database, traces, etc.
   * @param config - Transaction configuration options
   */
  runTransaction<T>(callback: () => Promise<T>, config?: Config): Promise<T>;

  /**
   * Register function as DBOS transaction, to be called within the context
   *  of a transaction on this data source.
   *
   * Providing a static version of this functionality is optional.
   *
   * @param func - Function to wrap
   * @param config - Transaction settings, including function `name`
   * @param target - Class name, or class ctor/prototype
   * @returns Wrapped function, to be called instead of `func`
   */
  registerTransaction<This, Args extends unknown[], Return>(
    func: (this: This, ...args: Args) => Promise<Return>,
    config?: Config & FunctionName,
  ): (this: This, ...args: Args) => Promise<Return>;

  /**
   * Produce a Stage 2 method decorator
   * @param config - Configuration to apply to the decorated method
   */
  transaction(
    config?: Config,
  ): <This, Args extends unknown[], Return>(
    target: object,
    propertyKey: string,
    descriptor: TypedPropertyDescriptor<(this: This, ...args: Args) => Promise<Return>>,
  ) => TypedPropertyDescriptor<(this: This, ...args: Args) => Promise<Return>>;

  // In addition to the named methods above, there should also be a way to get the
  //  strongly-typed transaction client object:
  //   `static get client(): WhateverClient;`
  //   `get client(): WhateverClient;`

  // A static way to create or migrate the DS's transaction schema out of band, for use with
  //  `runMigrations: false`, built on `initializeDataSourceSchemaPG`:
  //   `static async initializeDBOSSchema(c: Config | Connection, schemaName?: string, options?: { applicationRole?: string })`
}

/// Calling into DBOS

/**
 * This function is to be called by `DataSourceTransactionHandler` instances,
 *   with bits of user code to be run as transactions.
 * 1. The DS validates the type of config and provides the name
 * 2. The transaction will be started inside here, with a durable sysdb checkpoint.
 * 3. The DS will in turn be called upon to run the callback in a transaction context
 * @param callback - User callback function
 * @param funcName - Function name, for recording in system DB
 * @param options - Data source name and configuration
 * @returns the return from `callback`
 */
export async function runTransaction<T>(
  callback: () => Promise<T>,
  funcName: string,
  options: { dsName: string; config?: unknown },
) {
  ensureDBOSIsLaunched('transactions');
  const ds = getTransactionalDataSource(options.dsName);

  if (!DBOS.isWithinWorkflow()) {
    if (DBOS.isInTransaction()) {
      throw new DBOSInvalidWorkflowTransitionError(`Invalid call to \`${funcName}\` inside a \`transaction\``);
    }
    return await runWithDataSourceContext(0, async () => {
      return await ds.invokeTransactionFunction(options.config ?? {}, undefined, callback);
    });
  }
  if (!DBOS.isInWorkflow()) {
    throw new DBOSInvalidWorkflowTransitionError(
      `Invalid call to \`${funcName}\` inside a \`step\` or \`transaction\``,
    );
  }

  recordDataSourceUse(ds);
  const callnum = functionIDGetIncrement();

  const tracer = DBOSExecutor.globalInstance!.tracer;
  const span = tracer.startSpan(
    funcName,
    {
      operationUUID: DBOS.workflowID,
      operationType: OperationType.TRANSACTION,
      operationName: funcName,
      authenticatedUser: DBOS.authenticatedUser,
      assumedRole: DBOS.assumedRole,
      authenticatedRoles: DBOS.authenticatedRoles,
    },
    DBOS.span,
  );

  try {
    const res = await runWithTrace(span, async () => {
      return await DBOSExecutor.globalInstance!.runInternalStep<T>(
        async () => {
          return await runWithDataSourceContext(callnum, async () => {
            return await ds.invokeTransactionFunction(options.config ?? {}, undefined, callback);
          });
        },
        funcName,
        // The isInWorkflow check above guarantees workflowID is set.
        DBOS.workflowID!,
        callnum,
      );
    });

    span.setStatus({ code: SpanStatusCode.OK });
    DBOSExecutor.globalInstance!.tracer.endSpan(span);
    return res;
  } catch (err) {
    const e = err as Error;
    span.setStatus({ code: SpanStatusCode.ERROR, message: e.message });
    DBOSExecutor.globalInstance!.tracer.endSpan(span);
    throw err;
  }
}

/** Note that the running workflow called `ds`, so its completion clears `ds`'s checkpoints. */
function recordDataSourceUse(ds: DataSourceTransactionHandler) {
  // Recorded before the step runs, so a replayed step still clears an earlier execution's rows.
  getCurrentContextStore()?.usedDataSources?.add(ds);
}

// Transaction wrapper
export function registerTransaction<This, Args extends unknown[], Return, Config extends FunctionName>(
  dsName: string,
  func: (this: This, ...args: Args) => Promise<Return>,
  config?: Config,
): (this: This, ...args: Args) => Promise<Return> {
  const funcName = config?.name ?? func.name;
  const reg = wrapDBOSFunctionAndRegister(config?.ctorOrProto, config?.className, funcName, funcName, func);

  const invokeWrapper = async function (this: This, ...rawArgs: Args): Promise<Return> {
    ensureDBOSIsLaunched('transactions');
    const ds = getTransactionalDataSource(dsName);
    const callFunc = reg.registeredFunction ?? reg.origFunction;

    if (!DBOS.isWithinWorkflow()) {
      if (DBOS.isInTransaction()) {
        throw new DBOSInvalidWorkflowTransitionError(
          'Invalid call to a `transaction` function from within a `transaction`',
        );
      }
      return await runWithDataSourceContext(0, async () => {
        return await ds.invokeTransactionFunction(config, this, callFunc, ...rawArgs);
      });
    }

    if (DBOS.isInTransaction() || DBOS.isInStep()) {
      throw new DBOSInvalidWorkflowTransitionError(
        'Invalid call to a `transaction` function from within a `step` or `transaction`',
      );
    }

    recordDataSourceUse(ds);
    const tracer = DBOSExecutor.globalInstance!.tracer;
    const span = tracer.startSpan(
      funcName,
      {
        operationUUID: DBOS.workflowID,
        operationType: OperationType.TRANSACTION,
        operationName: funcName,
        authenticatedUser: DBOS.authenticatedUser,
        assumedRole: DBOS.assumedRole,
        authenticatedRoles: DBOS.authenticatedRoles,
      },
      DBOS.span,
    );

    const callnum = functionIDGetIncrement();
    try {
      const res = await runWithTrace(span, async () => {
        return await DBOSExecutor.globalInstance!.runInternalStep<Return>(
          async () => {
            return await runWithDataSourceContext(callnum, async () => {
              return await ds.invokeTransactionFunction(config, this, callFunc, ...rawArgs);
            });
          },
          funcName,
          DBOS.workflowID!,
          callnum,
        );
      });
      span.setStatus({ code: SpanStatusCode.OK });
      DBOSExecutor.globalInstance!.tracer.endSpan(span);
      return res;
    } catch (err) {
      const e = err as Error;
      span.setStatus({ code: SpanStatusCode.ERROR, message: e.message });
      DBOSExecutor.globalInstance!.tracer.endSpan(span);
      throw err;
    }
  };

  registerFunctionWrapper(invokeWrapper, reg);

  Object.defineProperty(invokeWrapper, 'name', {
    value: funcName,
  });

  return invokeWrapper;
}

/**
 * Register a transactional data source, that helps DBOS provide
 *  transactional access to user databases
 * @param name - Registered name for the data source
 * @param ds - Transactional data source provider
 */
export function registerDataSource(ds: DataSourceTransactionHandler) {
  registerTransactionalDataSource(ds.name, ds);
}

/// Postgres helper routines

/** Isolation typically supported by application databases */
export const PGIsolationLevel = Object.freeze({
  ReadUncommitted: 'READ UNCOMMITTED',
  ReadCommitted: 'READ COMMITTED',
  RepeatableRead: 'REPEATABLE READ',
  Serializable: 'SERIALIZABLE',
} as const);

type ValuesOf<T> = T[keyof T];
export type PGIsolationLevel = ValuesOf<typeof PGIsolationLevel>;

/**
 * Configuration for Postgres-like transactions
 */
export interface PGTransactionConfig {
  /** Isolation level to request from underlying app database */
  isolationLevel?: PGIsolationLevel;
  /** If set, request read-only transaction from underlying app database */
  readOnly?: boolean;
}

/** Error types re-exported so data sources can raise and recognize DBOS-typed failures. */
export { DBOSError, DBOSWorkflowConflictError };

/**
 * Throw DBOSWorkflowConflictError if the calling execution no longer owns `workflowID`.
 *
 * Data sources call this inside their transaction, after inserting the step's checkpoint:
 * that row makes a later owner's insert wait on this commit, so a stale execution rolls
 * back instead of applying a step the new owner also runs. The error must be rethrown
 * as is, never recorded as the step's outcome.
 */
export async function assertStillOwnsWorkflow(workflowID: string): Promise<void> {
  const ownerXid = currentOwnerXid(workflowID);
  // No token means nothing to fence on, as in a transaction run outside the workflow's own context.
  if (ownerXid === undefined) return;
  const owner = await DBOSExecutor.globalInstance!.systemDatabase.getWorkflowOwner(workflowID);
  if (owner !== ownerXid) {
    throw new DBOSWorkflowConflictError(workflowID);
  }
}

/** The checkpoint row's ID: the workflow ID, prefixed by its shard key on a sharded system database. */
export function checkpointWorkflowID(workflowID: string): string {
  const key = DBOSExecutor.globalInstance!.systemDatabase.keyHint(workflowID);
  return key === undefined ? workflowID : `${[...key].length}:${key}:${workflowID}`;
}

/**
 * Internal signal that a concurrent duplicate execution recorded this step's outcome first.
 * Data sources throw this from their completion insert so the user transaction rolls back
 * and the recorded outcome is replayed instead; it is never surfaced to user code.
 */
export class DBOSStepAlreadyRecordedError extends Error {
  constructor(workflowID: string, stepID: number) {
    super(`Step ${stepID} of workflow ${workflowID} was already recorded by a concurrent execution`);
    this.name = 'DBOSStepAlreadyRecordedError';
  }
}

/**
 * Deliver a transaction outcome recorded by an earlier or concurrent execution.
 * Data sources share this between their pre-execution check and their conflict handler
 * so the two paths cannot drift apart.
 */
export function replayRecordedStep<Return>(recorded: { output?: string | null; error?: string | null }): Return {
  DBOS.span?.setAttribute('cached', true);
  // Discriminate on the value: a raw row carries both keys, with the unused one null.
  if (typeof recorded.error === 'string') {
    throw SuperJSON.parse(recorded.error);
  }
  return (recorded.output ? SuperJSON.parse(recorded.output) : null) as Return;
}

/** An outcome a data source recorded for a transaction step. */
export type RecordedTransactionStep = { output?: string | null; error?: string | null };

export interface DataSourceTransactionOptions<Return> {
  workflowID: string | undefined;
  stepID: number | undefined;
  /** Whether the transaction's outcome is checked for and recorded in the data source. */
  saveResults: boolean;
  readOnly: boolean;
  checkExecution: () => Promise<RecordedTransactionStep | undefined>;
  recordError: (serializedError: string) => Promise<void>;
  /** Run one transaction, passing the user function and its output recording through `body` inside it. */
  attempt: (body: <T>(fn: () => Promise<T>) => Promise<T>, forbidRetry: () => void) => Promise<Return>;
  /** The driver's own transient connection failures, checked against every error in the chain. */
  isDriverRetriable?: (error: unknown) => boolean;
  /** The driver's errors that must never be retried whatever they carry, checked against every error in the chain. */
  isDriverNonRetriable?: (error: unknown) => boolean;
  /** Whether an error in the chain came from one of the driver's queries, so a network failure in it is the database's; one with a cause is judged by that cause alone. */
  isDriverQueryError?: (error: unknown) => boolean;
  /** Whether an error's message may quote the query, its arguments or row data, so its text says nothing about the connection. */
  isDriverMessageQuoting?: (error: unknown) => boolean;
  /** The database error a driver hides outside the cause chain, if any. */
  unwrapDriverError?: (error: unknown) => unknown;
  /** Set when the driver can fail a transaction while its user function still runs, so a retry could overlap it. */
  mayAbandonFunction?: boolean;
}

/** Where an attempt failed: 'body' covers the user function and its output recording, 'commit' what follows. */
type TransactionPhase = 'start' | 'body' | 'commit';

type RetryKind = 'serialization' | 'connection';

function transactionRetryKind<Return>(
  error: unknown,
  phase: TransactionPhase,
  functionRunning: boolean,
  options: DataSourceTransactionOptions<Return>,
): RetryKind | undefined {
  if (isDriverNonRetriable(error, options)) return undefined;
  const errors = options.unwrapDriverError ? [error, options.unwrapDriverError(error)] : [error];
  // A deadlock victim's transaction is rolled back like a serialization failure's, so it reruns the same way.
  if (errors.some((e) => isPGRetriableTransactionError(e) || getPGErrorCode(e) === '40P01')) return 'serialization';
  // A commit cut off without a recorded outcome may have landed, so running the transaction again could apply it twice.
  if (phase === 'commit' && !options.saveResults && !options.readOnly) return undefined;
  if (functionRunning && options.mayAbandonFunction) return undefined;
  if (
    errors.some(
      (e) =>
        retriableSQLState(e) ||
        lostConnectionMessage(e, options) ||
        isDriverRetriable(e, options) ||
        isDriverNetworkFailure(e, options),
    )
  ) {
    return 'connection';
  }
  // Generic network failures inside the user function may come from something other than this database.
  if (phase !== 'body' && errors.some((e) => retriableSQLState(e) || networkFailure(e, options))) return 'connection';
  return undefined;
}

// The SQLSTATEs that mean a connection or server condition a rerun can outlast; whole classes also hold deterministic failures, such as 08P01 or 53200.
const RETRIABLE_SQLSTATES = new Set([
  '08000', // connection_exception
  '08001', // sqlclient_unable_to_establish_sqlconnection
  '08003', // connection_does_not_exist
  '08004', // sqlserver_rejected_establishment_of_sqlconnection
  '08006', // connection_failure
  '40003', // statement_completion_unknown
  '40P01', // deadlock_detected: the victim's transaction rolled back
  '53300', // too_many_connections
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
  '57P05', // idle_session_timeout: a pooled connection that sat idle too long
]);

function retriableSQLState(error: unknown): boolean {
  for (const e of unwrapErrors(error)) {
    if (isPgDatabaseError(e) && RETRIABLE_SQLSTATES.has(e.code ?? '')) return true;
  }
  return false;
}

function isConnectionRetriable<Return>(error: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  if (isDriverNonRetriable(error, options)) return false;
  const errors = options.unwrapDriverError ? [error, options.unwrapDriverError(error)] : [error];
  return errors.some((e) => retriableSQLState(e) || networkFailure(e, options) || isDriverRetriable(e, options));
}

// Server errors and driver query wrappers can quote the failed statement and its parameters in their messages.
function messageMayQuoteQuery<Return>(e: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  if (isPgDatabaseError(e) || options.isDriverMessageQuoting?.(e)) return true;
  return !!options.isDriverQueryError?.(e) && (e as { cause?: unknown }).cause !== undefined;
}

function lostConnectionMessage<Return>(error: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  for (const e of unwrapErrors(error)) {
    if (e instanceof Error && !messageMayQuoteQuery(e, options) && messageLooksLikeLostPgConnection(e.message)) {
      return true;
    }
  }
  return false;
}

function networkFailure<Return>(error: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  for (const e of unwrapErrors(error)) {
    if (e && typeof e === 'object' && nodeErrnoLooksRetryable(e)) return true;
    if (messageMayQuoteQuery(e, options)) continue;
    if (e instanceof Error) {
      if ((e.stack && messageLooksRetryable(e.stack)) || (e.message && messageLooksRetryable(e.message))) return true;
    } else if (messageLooksRetryable(String(e))) {
      return true;
    }
  }
  return false;
}

function isDriverNetworkFailure<Return>(error: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  const isQueryError = options.isDriverQueryError;
  if (!isQueryError) return false;
  for (const e of unwrapErrors(error)) {
    if (isQueryError(e) && (retriableSQLState(e) || networkFailure(e, options))) return true;
  }
  return false;
}

function isDriverNonRetriable<Return>(error: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  const isNonRetriable = options.isDriverNonRetriable;
  if (!isNonRetriable) return false;
  for (const e of unwrapErrors(error)) {
    if (isNonRetriable(e)) return true;
  }
  return false;
}

function isDriverRetriable<Return>(error: unknown, options: DataSourceTransactionOptions<Return>): boolean {
  const isRetriable = options.isDriverRetriable;
  if (!isRetriable) return false;
  for (const e of unwrapErrors(error)) {
    if (isRetriable(e)) return true;
  }
  return false;
}

// A connection that keeps dying while the function runs is likely killed by the function itself, such as by a query that crashes the server.
const MAX_FUNCTION_CONNECTION_RETRIES = 10;

/** Run a data source transaction, retrying transient failures instead of recording them as the step's outcome. */
export async function runDataSourceTransaction<Return>(options: DataSourceTransactionOptions<Return>): Promise<Return> {
  const { workflowID, stepID, saveResults } = options;

  let serializationWaitMS = 1;
  const serializationBackoffFactor = 1.5;
  const maxSerializationWaitMS = 2000;

  // Read per call so the backoff stays tunable.
  let connectionBackoffSec = dbRetryConfig.initialBackoffSec;
  let connectionRetries = 0;
  let functionConnectionRetries = 0;

  const waitToRetry = async (kind: RetryKind, error: unknown) => {
    if (kind === 'serialization') {
      DBOS.span?.addEvent('TXN SERIALIZATION FAILURE', { retryWaitMillis: serializationWaitMS }, performance.now());
      await sleepms(serializationWaitMS);
      serializationWaitMS = Math.min(serializationWaitMS * serializationBackoffFactor, maxSerializationWaitMS);
      return;
    }
    if (workflowID !== undefined) {
      // Stop retrying for a cancelled workflow; a failed check just leaves the retry to go on.
      await DBOSExecutor.globalInstance?.systemDatabase.checkIfCanceled(workflowID).catch((e: unknown) => {
        if (e instanceof DBOSWorkflowCancelledError) throw e;
      });
    }
    connectionRetries++;
    const waitSec = connectionBackoffSec * (0.5 + Math.random());
    const where = workflowID !== undefined ? ` in step ${stepID} of workflow ${workflowID}` : '';
    const message = error instanceof Error ? error.message : String(error);
    DBOSExecutor.globalInstance?.logger.warn(
      `Transaction${where} hit a transient database error: ${message}. ` +
        `Retrying in ${waitSec.toFixed(2)}s (attempt ${connectionRetries})`,
    );
    DBOS.span?.addEvent('TXN CONNECTION FAILURE', { retryWaitMillis: waitSec * 1000 }, performance.now());
    await sleepms(waitSec * 1000);
    connectionBackoffSec = Math.min(connectionBackoffSec * 2, dbRetryConfig.maxBackoffSec);
  };

  // For the data source's own bookkeeping queries, which run outside the user's transaction.
  const retryingConnection = async <T>(operation: () => Promise<T>): Promise<T> => {
    while (true) {
      try {
        return await operation();
      } catch (error) {
        if (!isConnectionRetriable(error, options)) throw error;
        await waitToRetry('connection', error);
      }
    }
  };

  // A duplicate execution won the race, so its recorded outcome is the durable one.
  const replayConflictingStep = async (): Promise<Return> => {
    const recorded = await retryingConnection(options.checkExecution);
    if (recorded === undefined) {
      throw new DBOSError(
        `Step ${stepID} of workflow ${workflowID} conflicted with a concurrent execution, but no recorded outcome was found`,
      );
    }
    return replayRecordedStep<Return>(recorded);
  };

  while (true) {
    // Check to see if this transaction has already been executed
    const recorded = saveResults ? await retryingConnection(options.checkExecution) : undefined;
    if (recorded) {
      return replayRecordedStep<Return>(recorded);
    }

    const progress = { phase: 'start' as TransactionPhase, functionRunning: false, retryForbidden: false };
    try {
      return await options.attempt(
        async (fn) => {
          progress.phase = 'body';
          progress.functionRunning = true;
          const result = await fn().finally(() => {
            progress.functionRunning = false;
          });
          progress.phase = 'commit';
          return result;
        },
        () => {
          // The attempt ended in a way the outcome checks cannot see, such as user code committing it.
          progress.retryForbidden = true;
        },
      );
    } catch (error) {
      if (saveResults && error instanceof DBOSStepAlreadyRecordedError) {
        return await replayConflictingStep();
      }
      // The new owner wins; recording an error here would replay it as this step's outcome.
      if (error instanceof DBOSWorkflowConflictError) throw error;

      let retryKind = progress.retryForbidden
        ? undefined
        : transactionRetryKind(error, progress.phase, progress.functionRunning, options);
      if (retryKind === 'connection' && progress.phase === 'body') {
        if (functionConnectionRetries >= MAX_FUNCTION_CONNECTION_RETRIES) {
          const where = workflowID !== undefined ? ` in step ${stepID} of workflow ${workflowID}` : '';
          DBOSExecutor.globalInstance?.logger.warn(
            `Transaction${where} lost its connection while running ${functionConnectionRetries + 1} times; not retrying again`,
          );
          retryKind = undefined;
        } else {
          functionConnectionRetries++;
        }
      }
      if (retryKind !== undefined) {
        await waitToRetry(retryKind, error);
        continue;
      }

      if (saveResults) {
        try {
          await retryingConnection(() => options.recordError(SuperJSON.stringify(error)));
        } catch (recordError) {
          if (recordError instanceof DBOSStepAlreadyRecordedError) {
            return await replayConflictingStep();
          }
          throw recordError;
        }
      }
      throw error;
    }
  }
}

function createTransactionCompletionTablePG(schemaName: string): string {
  return `
  CREATE TABLE IF NOT EXISTS ${quoteIdent(schemaName)}.transaction_completion (
    workflow_id TEXT NOT NULL,
    function_num INT4 NOT NULL,
    output TEXT,
    error TEXT,
    created_at BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM now())*1000)::bigint,
    PRIMARY KEY (workflow_id, function_num)
  );
`;
}

/// Data source schema migrations

/** Records the data source schema version; separate from the system database's `dbos_migrations`, since the two may share a schema. */
export const DATASOURCE_MIGRATIONS_TABLE = 'dbos_transaction_completion_migrations';

/** Longest a migrating transaction may sit idle while holding the migration lock. */
const MIGRATION_IDLE_TIMEOUT = '30s';

/** Options shared by data source constructors. */
export interface DataSourceMigrationOptions {
  /**
   * Whether `initialize` creates and migrates the data source's DBOS schema. Defaults to true.
   * When false, it only verifies the schema is migrated, so the role needs no DDL privileges;
   * migrate out of band with the data source's static `initializeDBOSSchema`.
   */
  runMigrations?: boolean;
}

/** Runs one parameter-free SQL statement and returns its rows. */
export type DataSourceSQLExecutor = (sql: string) => Promise<ReadonlyArray<Record<string, unknown>>>;

/** The data source schema migrations, in order; migration N moves the schema to version N. */
export function getDataSourceMigrationsPG(schemaName: string = 'dbos'): string[] {
  // Migration 1 is IF NOT EXISTS so schemas created before versioning adopt it cleanly.
  return [createTransactionCompletionTablePG(schemaName)];
}

function quoteLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

async function pgTableExists(exec: DataSourceSQLExecutor, schemaName: string, table: string): Promise<boolean> {
  // pg_catalog, not information_schema, which hides tables the role holds no grant on.
  const rows = await exec(
    `SELECT 1 AS present FROM pg_catalog.pg_tables WHERE schemaname = ${quoteLiteral(schemaName)} AND tablename = ${quoteLiteral(table)}`,
  );
  return rows.length > 0;
}

async function readDataSourceVersion(exec: DataSourceSQLExecutor, schemaName: string): Promise<number> {
  if (!(await pgTableExists(exec, schemaName, DATASOURCE_MIGRATIONS_TABLE))) return 0;
  const rows = await exec(`SELECT version FROM ${quoteIdent(schemaName)}.${DATASOURCE_MIGRATIONS_TABLE}`);
  return rows.length > 0 ? Number(rows[0].version) : 0;
}

/**
 * Bring the data source schema to the latest version. `exec` must run every statement in one
 * transaction, so the advisory lock serializes concurrent migrators until it commits.
 * Issues no DDL when the schema is already at or ahead of the latest version.
 */
export async function migrateDataSourcePG(exec: DataSourceSQLExecutor, schemaName: string = 'dbos'): Promise<void> {
  const migrations = getDataSourceMigrationsPG(schemaName);
  const latest = migrations.length;
  if ((await readDataSourceVersion(exec, schemaName)) >= latest) return;

  // A frozen or partitioned migrator's session is killed, rolling back and releasing the lock.
  await exec(`SET LOCAL idle_in_transaction_session_timeout = '${MIGRATION_IDLE_TIMEOUT}'`);
  const versionRows = await exec('SELECT version() AS version');
  const serverVersion = versionRows[0]?.version;
  // CockroachDB has no pg_advisory_xact_lock, so it migrates unserialized.
  if (!(typeof serverVersion === 'string' && /cockroachdb/i.test(serverVersion))) {
    // The function sits in FROM so no client has to decode its void result.
    await exec(
      `SELECT 1 AS locked FROM pg_advisory_xact_lock(${advisoryLockKey(`dbos.datasource_migrations.${schemaName}`)})`,
    );
  }
  const current = await readDataSourceVersion(exec, schemaName);
  if (current >= latest) return;

  const quotedSchema = quoteIdent(schemaName);
  const table = `${quotedSchema}.${DATASOURCE_MIGRATIONS_TABLE}`;
  // Check first: CREATE ... IF NOT EXISTS still demands the CREATE privilege.
  const schemaRows = await exec(
    `SELECT 1 AS present FROM pg_catalog.pg_namespace WHERE nspname = ${quoteLiteral(schemaName)}`,
  );
  if (schemaRows.length === 0) {
    await exec(`CREATE SCHEMA ${quotedSchema}`);
  }
  if (!(await pgTableExists(exec, schemaName, DATASOURCE_MIGRATIONS_TABLE))) {
    await exec(`CREATE TABLE ${table} (version BIGINT NOT NULL PRIMARY KEY)`);
  }

  for (let v = current + 1; v <= latest; v++) {
    await exec(migrations[v - 1]);
  }
  await exec(
    current === 0 ? `INSERT INTO ${table} (version) VALUES (${latest})` : `UPDATE ${table} SET version = ${latest}`,
  );
}

/** Throw unless the data source schema is migrated, creating and changing nothing. */
export async function verifyDataSourcePG(
  exec: DataSourceSQLExecutor,
  schemaName: string = 'dbos',
  dataSourceName?: string,
): Promise<void> {
  const current = await readDataSourceVersion(exec, schemaName);
  const latest = getDataSourceMigrationsPG(schemaName).length;
  // A schema ahead of this build belongs to a newer peer, which migration also tolerates.
  if (current < latest) {
    const which = dataSourceName ? `Data source '${dataSourceName}'` : 'Data source';
    throw new DBOSInitializationError(
      `${which} schema '${schemaName}' is at transaction schema version ${current}, but this version of DBOS ` +
        `requires ${latest}. This data source is configured with runMigrations disabled, so it will not migrate it: ` +
        `either migrate it out of band (the data source's static \`initializeDBOSSchema\`) or enable runMigrations.`,
    );
  }
}

/** The minimal grants a data source needs at runtime: read the version, read and write checkpoints. */
export function getDataSourcePermissionsSQL(schemaName: string, roleName: string): string[] {
  const quotedSchema = quoteIdent(schemaName);
  const quotedRole = quoteIdent(roleName);
  return [
    `GRANT USAGE ON SCHEMA ${quotedSchema} TO ${quotedRole}`,
    `GRANT SELECT, INSERT, DELETE ON ${quotedSchema}.transaction_completion TO ${quotedRole}`,
    `GRANT SELECT ON ${quotedSchema}.${DATASOURCE_MIGRATIONS_TABLE} TO ${quotedRole}`,
  ];
}

/** Migrate the data source schema in one transaction, then grant `applicationRole` its runtime permissions. */
export async function initializeDataSourceSchemaPG(
  exec: DataSourceSQLExecutor,
  schemaName: string = 'dbos',
  applicationRole?: string,
): Promise<void> {
  await migrateDataSourcePG(exec, schemaName);
  if (applicationRole) {
    for (const stmt of getDataSourcePermissionsSQL(schemaName, applicationRole)) {
      await exec(stmt);
    }
  }
}

const SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/;

function getPGErrorCode(error: unknown): string | undefined {
  // Some clients wrap the driver's error, so follow the cause chain to find the code.
  for (let depth = 0, e = error; e && typeof e === 'object' && depth < 10; depth++) {
    // Only a SQLSTATE ends the search, so a wrapper's own code cannot shadow the driver's.
    const code = (e as { code?: unknown }).code;
    if (typeof code === 'string' && SQLSTATE_PATTERN.test(code)) {
      return code;
    }
    e = (e as { cause?: unknown }).cause;
  }
  return undefined;
}

export function isPGRetriableTransactionError(error: unknown): boolean {
  return getPGErrorCode(error) === '40001';
}

export function isPGKeyConflictError(error: unknown): boolean {
  return getPGErrorCode(error) === '23505';
}

/** Add error handlers for active and idle connections */
export function guardDataSourcePoolPG(pool: Pool, dataSourceType: string): void {
  const warn = (where: string, err: Error) => {
    const code = (err as { code?: unknown }).code;
    (DBOSExecutor.globalInstance?.logger ?? DBOS.logger).warn(
      `Unexpected error ${where}${typeof code === 'string' ? ` (${code})` : ''}: ${errorStackWithCause(err)}`,
    );
  };
  // idle connections
  pool.on('error', (err: Error) => warn(`in ${dataSourceType} pool`, err));

  const onClientError = (err: Error) => warn(`on a ${dataSourceType} connection`, err);
  // active connections
  pool.on('acquire', (client) => client.on('error', onClientError));
  pool.on('release', (_err, client) => client.removeListener('error', onClientError));
}
