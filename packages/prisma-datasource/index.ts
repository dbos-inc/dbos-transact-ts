import { DBOS, FunctionName } from '@dbos-inc/dbos-sdk';
import {
  type DataSourceTransactionHandler,
  DBOSStepAlreadyRecordedError,
  assertStillOwnsWorkflow,
  checkpointWorkflowID,
  registerTransaction,
  runTransaction,
  DBOSDataSource,
  registerDataSource,
  DataSourceMigrationOptions,
  DataSourceSQLExecutor,
  initializeDataSourceSchemaPG,
  migrateDataSourcePG,
  verifyDataSourcePG,
  runDataSourceTransaction,
} from '@dbos-inc/dbos-sdk/datasource';
import { AsyncLocalStorage } from 'async_hooks';
import { SuperJSON } from 'superjson';

// Prisma reports a failed raw query's SQLSTATE in `meta` rather than on the error itself,
// and reports a write conflict raised by its own query API as P2034 with no SQLSTATE at all.
function unwrapPrismaError(error: unknown): unknown {
  const prismaError = (error as { code?: unknown; meta?: unknown } | null) ?? undefined;
  if (prismaError?.code === 'P2034') {
    return { code: '40001' };
  }
  const meta = prismaError?.meta;
  return meta && typeof meta === 'object' && 'code' in meta ? meta : error;
}

// Unreachable server, connect timeout, closed connection, and pool timeout.
const PRISMA_CONNECTION_ERRORS = new Set(['P1001', 'P1002', 'P1017', 'P2024']);

// Every Prisma client error carries clientVersion, and its message can quote the call's arguments, source lines or row data.
function isPrismaError(error: unknown): boolean {
  return error instanceof Error && 'clientVersion' in error;
}

function isPrismaConnectionError(error: unknown): boolean {
  const { code, message } = (error ?? {}) as { code?: unknown; message?: unknown };
  if (typeof code !== 'string') return false;
  if (PRISMA_CONNECTION_ERRORS.has(code)) return true;
  // P2028 also reports an expired transaction, which a slow transaction would only repeat; only a start timeout is retried.
  return code === 'P2028' && typeof message === 'string' && message.includes('Unable to start a transaction');
}

function isPrismaTransactionExpired(error: unknown): boolean {
  return (error as { code?: unknown } | null)?.code === 'P2028' && !isPrismaConnectionError(error);
}

type PrismaLike = {
  $connect: () => Promise<void>;
  $disconnect: () => Promise<void>;
  $queryRawUnsafe<T = unknown>(query: unknown, ...values: unknown[]): Promise<T>;
  $executeRawUnsafe(query: unknown, ...values: unknown[]): Promise<number>;
};

type PrismaLikeTx = {
  $queryRawUnsafe<T = unknown>(query: TemplateStringsArray | string, ...values: unknown[]): Promise<T>;
  $executeRawUnsafe(query: TemplateStringsArray | string, ...values: unknown[]): Promise<number>;
  $transaction: (tf: (tx: PrismaLike) => Promise<unknown>, config?: unknown) => Promise<unknown>;
};

interface PrismaDataSourceContext {
  client: PrismaLike;
  owner: PrismaTransactionHandler;
}

type TransactionIsolationLevel = 'ReadUncommitted' | 'ReadCommitted' | 'RepeatableRead' | 'Serializable';

export type TransactionConfig = {
  isolationLevel?: TransactionIsolationLevel;
  readOnly?: boolean;
  name?: string;
};

const asyncLocalCtx = new AsyncLocalStorage<PrismaDataSourceContext>();

function prismaExecutor(prisma: PrismaLike): DataSourceSQLExecutor {
  return async (text) => {
    // Only queries return rows; statements go through $executeRawUnsafe, which decodes no result columns.
    if (/^\s*SELECT\b/i.test(text)) {
      return await prisma.$queryRawUnsafe<Record<string, unknown>[]>(text);
    }
    await prisma.$executeRawUnsafe(text);
    return [];
  };
}

// Waiting on a concurrent migrator's lock or on the system database can outlast Prisma's default interactive-transaction timeout.
const LONG_TRANSACTION_OPTIONS = { maxWait: 60_000, timeout: 60_000 };

class PrismaTransactionHandler implements DataSourceTransactionHandler {
  readonly schemaName: string;

  constructor(
    readonly name: string,
    private readonly prismaAccess: PrismaLike | (() => PrismaLike),
    schemaName: string = 'dbos',
    private readonly options: DataSourceMigrationOptions = {},
  ) {
    this.schemaName = schemaName;
  }

  get #prismaDB() {
    if (!this.prismaAccess) {
      throw new Error(`DataSource ${this.name} is not initialized.`);
    }
    if (typeof this.prismaAccess === 'function') {
      const p = this.prismaAccess();
      if (!p) {
        throw new Error(`DataSource ${this.name} is not initialized.`);
      }
      return p;
    }
    return this.prismaAccess;
  }

  async initialize(): Promise<void> {
    if (this.options.runMigrations === false) {
      await verifyDataSourcePG(prismaExecutor(this.#prismaDB), this.schemaName, this.name);
      return;
    }

    try {
      await (this.#prismaDB as unknown as PrismaLikeTx).$transaction(
        (tx) => migrateDataSourcePG(prismaExecutor(tx), this.schemaName),
        LONG_TRANSACTION_OPTIONS,
      );
    } catch (err) {
      throw new Error(
        `In initialization of 'PrismaDataSource' ${this.name}: The '${this.schemaName}' transaction schema could not be migrated: ${(err as Error).message}. This should be added to your database migrations.
          See: https://docs.dbos.dev/typescript/tutorials/transaction-tutorial#installing-the-dbos-schema`,
      );
    }
  }

  destroy(): Promise<void> {
    return Promise.resolve();
  }

  async deleteCheckpoints(workflowID: string, startStep: number, beforeCommit?: () => Promise<void>): Promise<void> {
    await (this.#prismaDB as unknown as PrismaLikeTx).$transaction(async (client) => {
      await client.$executeRawUnsafe(
        `DELETE FROM "${this.schemaName}".transaction_completion
        WHERE workflow_id = $1 AND function_num >= $2`,
        checkpointWorkflowID(workflowID),
        startStep,
      );
      await beforeCommit?.();
    });
  }

  async #checkExecution(
    client: PrismaLike,
    workflowID: string,
    stepID: number,
  ): Promise<{ output: string | null } | { error: string } | undefined> {
    type Result = { output: string | null; error: string | null };
    const result = await client.$queryRawUnsafe<Result[]>(
      `SELECT output, error FROM "${this.schemaName}".transaction_completion
      WHERE workflow_id = $1 AND function_num = $2`,
      checkpointWorkflowID(workflowID),
      stepID,
    );
    if (result?.[0] === undefined) {
      return undefined;
    }
    const { output, error } = result[0];
    return error !== null ? { error } : { output };
  }

  async #recordError(workflowID: string, stepID: number, error: string): Promise<void> {
    while (true) {
      try {
        // $executeRawUnsafe reports affected rows, so DO NOTHING yields 0 when a duplicate won.
        await (this.#prismaDB as unknown as PrismaLikeTx).$transaction(async (client) => {
          const inserted = await client.$executeRawUnsafe(
            `INSERT INTO "${this.schemaName}".transaction_completion (workflow_id, function_num, error)
             VALUES ($1, $2, $3)
             ON CONFLICT (workflow_id, function_num) DO NOTHING`,
            checkpointWorkflowID(workflowID),
            stepID,
            error,
          );
          if (inserted === 0) {
            throw new DBOSStepAlreadyRecordedError(workflowID, stepID);
          }
          // Holding this step's row, so a later owner's insert waits on our commit.
          await assertStillOwnsWorkflow(workflowID);
        }, LONG_TRANSACTION_OPTIONS);
        return;
      } catch (e) {
        // The ownership check retries through a system database outage, which can outlast any timeout; recording again is safe.
        if (!isPrismaTransactionExpired(e)) throw e;
      }
    }
  }

  static async #recordOutput(
    client: PrismaLike,
    workflowID: string,
    stepID: number,
    output: string | null,
    schemaName: string,
  ): Promise<void> {
    const inserted = await client.$executeRawUnsafe(
      `INSERT INTO "${schemaName}".transaction_completion (workflow_id, function_num, output)
       VALUES ($1, $2, $3)
       ON CONFLICT (workflow_id, function_num) DO NOTHING`,
      checkpointWorkflowID(workflowID),
      stepID,
      output,
    );
    if (inserted === 0) {
      throw new DBOSStepAlreadyRecordedError(workflowID, stepID);
    }
    // Holding this step's row, so a later owner's insert waits on our commit.
    await assertStillOwnsWorkflow(workflowID);
  }

  async invokeTransactionFunction<This, Args extends unknown[], Return>(
    config: TransactionConfig | undefined,
    target: This,
    func: (this: This, ...args: Args) => Promise<Return>,
    ...args: Args
  ): Promise<Return> {
    const workflowID = DBOS.workflowID;
    const stepID = DBOS.stepID;
    if (workflowID !== undefined && stepID === undefined) {
      throw new Error('DBOS.stepID is undefined inside a workflow.');
    }

    const readOnly = config?.readOnly ?? false;
    const saveResults = !readOnly && workflowID !== undefined;

    return await runDataSourceTransaction<Return>({
      workflowID,
      stepID,
      saveResults,
      readOnly,
      checkExecution: () => this.#checkExecution(this.#prismaDB, workflowID!, stepID!),
      recordError: (error) => this.#recordError(workflowID!, stepID!, error),
      attempt: async (body) =>
        (await (this.#prismaDB as unknown as PrismaLikeTx).$transaction(
          async (client) => {
            // Prisma has no read-only option, and a retried commit relies on a read-only transaction not writing.
            if (readOnly) await client.$executeRawUnsafe('SET TRANSACTION READ ONLY');
            return body(async () => {
              // execute user's transaction function
              const result = await asyncLocalCtx.run({ client, owner: this }, async () => {
                return await func.call(target, ...args);
              });

              // save the output of read/write transactions
              if (saveResults) {
                await PrismaTransactionHandler.#recordOutput(
                  client,
                  workflowID,
                  stepID!,
                  SuperJSON.stringify(result),
                  this.schemaName,
                );
              }

              return result;
            });
          },
          { isolationLevel: config?.isolationLevel },
        )) as Return,
      isDriverRetriable: isPrismaConnectionError,
      isDriverMessageQuoting: isPrismaError,
      unwrapDriverError: unwrapPrismaError,
    });
  }
}

export class PrismaDataSource<PrismaClient> implements DBOSDataSource<TransactionConfig> {
  static #getClient(p?: PrismaTransactionHandler) {
    if (!DBOS.isInTransaction()) {
      throw new Error('invalid use of PrismaDataSource.client outside of a DBOS transaction.');
    }
    const ctx = asyncLocalCtx.getStore();
    if (!ctx) {
      throw new Error('invalid use of PrismaDataSource.client outside of a DBOS transaction.');
    }
    if (p && p !== ctx.owner) throw new Error('Request of `PrismaDataSource.client` from the wrong object.');
    return ctx.client;
  }

  get client(): PrismaClient {
    return PrismaDataSource.#getClient(this.#provider) as PrismaClient;
  }

  /**
   * Create or migrate the DBOS transaction schema, typically with a privileged role,
   * optionally granting `applicationRole` the minimal permissions to use it.
   */
  static async initializeDBOSSchema(
    prisma: PrismaLike,
    schemaName: string = 'dbos',
    options: { applicationRole?: string } = {},
  ) {
    await (prisma as unknown as PrismaLikeTx).$transaction(
      (tx) => initializeDataSourceSchemaPG(prismaExecutor(tx), schemaName, options.applicationRole),
      LONG_TRANSACTION_OPTIONS,
    );
  }

  static async uninitializeDBOSSchema(prisma: PrismaLike, schemaName: string = 'dbos') {
    await prisma.$executeRawUnsafe(`DROP TABLE IF EXISTS "${schemaName}".transaction_completion;`);
    await prisma.$executeRawUnsafe(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE;`);
  }

  #provider: PrismaTransactionHandler;

  constructor(
    readonly name: string,
    prismaAccess: PrismaLike | (() => PrismaLike),
    schemaName: string = 'dbos',
    options: DataSourceMigrationOptions = {},
  ) {
    this.#provider = new PrismaTransactionHandler(name, prismaAccess, schemaName, options);
    registerDataSource(this.#provider);
  }

  async runTransaction<T>(func: () => Promise<T>, config?: TransactionConfig) {
    return await runTransaction(func, config?.name ?? func.name, { dsName: this.name, config });
  }

  registerTransaction<This, Args extends unknown[], Return>(
    func: (this: This, ...args: Args) => Promise<Return>,
    config?: TransactionConfig & FunctionName,
  ): (this: This, ...args: Args) => Promise<Return> {
    return registerTransaction(this.name, func, config);
  }

  transaction(config?: TransactionConfig) {
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    const ds = this;
    return function decorator<This, Args extends unknown[], Return>(
      target: object,
      propertyKey: PropertyKey,
      descriptor: TypedPropertyDescriptor<(this: This, ...args: Args) => Promise<Return>>,
    ) {
      if (!descriptor.value) {
        throw Error('Use of decorator when original method is undefined');
      }

      descriptor.value = ds.registerTransaction(descriptor.value, {
        ...config,
        name: config?.name ?? String(propertyKey),
        ctorOrProto: target,
      });

      return descriptor;
    };
  }
}
