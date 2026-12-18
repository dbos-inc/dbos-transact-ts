// using https://github.com/knex/knex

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
import type { EventEmitter } from 'events';
import knex, { type Knex } from 'knex';
import { SuperJSON } from 'superjson';

interface transaction_completion {
  workflow_id: string;
  function_num: number;
  output: string | null;
  error: string | null;
}

interface KnexDataSourceContext {
  client: Knex.Transaction;
  owner: KnexTransactionHandler;
}

export type TransactionConfig = Pick<Knex.TransactionConfig, 'isolationLevel' | 'readOnly'> & {
  name?: string;
};

const asyncLocalCtx = new AsyncLocalStorage<KnexDataSourceContext>();

// Knex reports a full pool as a KnexTimeoutError, whose bare "operation timed out" form is a query timeout instead.
function isKnexAcquireTimeout(error: unknown): boolean {
  return (
    error instanceof Error &&
    error.name === 'KnexTimeoutError' &&
    error.message.startsWith('Knex: Timeout acquiring a connection')
  );
}

// A query timeout keeps the code of a failed cancel, and retrying would rerun the query the timeout bounded.
function isKnexQueryTimeout(error: unknown): boolean {
  if (!(error instanceof Error) || typeof (error as { timeout?: unknown }).timeout !== 'number') return false;
  return /^(Defined query timeout|After query timeout) of /.test(error.message);
}

// knex commits the transaction as soon as user code calls commit, while that code may still be running.
function reportUserCommit(client: Knex.Transaction, onCommit: () => void): Knex.Transaction {
  return new Proxy(client, {
    get(target, prop) {
      const value = Reflect.get(target, prop) as unknown;
      if (prop !== 'commit' || typeof value !== 'function') return value;
      return (...args: unknown[]) => {
        onCommit();
        return Reflect.apply(value, target, args) as unknown;
      };
    },
  });
}

function knexExecutor(knexDB: Knex): DataSourceSQLExecutor {
  return async (sql) => (await knexDB.raw<{ rows: Record<string, unknown>[] }>(sql)).rows;
}

class KnexTransactionHandler implements DataSourceTransactionHandler {
  #knexDBField: Knex | undefined;
  readonly schemaName: string;

  constructor(
    readonly name: string,
    private readonly config: Knex.Config,
    schemaName: string = 'dbos',
    private readonly options: DataSourceMigrationOptions = {},
  ) {
    this.schemaName = schemaName;
  }

  async initialize(): Promise<void> {
    const knexDB = this.#knexDBField;
    this.#knexDBField = knex(this.config);
    await knexDB?.destroy();

    if (this.options.runMigrations === false) {
      await verifyDataSourcePG(knexExecutor(this.#knexDBField), this.schemaName, this.name);
      return;
    }

    try {
      await this.#knexDBField.transaction((trx) => migrateDataSourcePG(knexExecutor(trx), this.schemaName));
    } catch (err) {
      throw new Error(
        `In initialization of 'KnexDataSource' ${this.name}: The '${this.schemaName}' transaction schema could not be migrated: ${(err as Error).message}. This should be added to your database migrations.
            See: https://docs.dbos.dev/typescript/tutorials/transaction-tutorial#installing-the-dbos-schema`,
      );
    }
  }

  async destroy(): Promise<void> {
    const knexDB = this.#knexDBField;
    this.#knexDBField = undefined;
    await knexDB?.destroy();
  }

  get #knexDB() {
    if (!this.#knexDBField) {
      throw new Error(`DataSource ${this.name} is not initialized.`);
    }
    return this.#knexDBField;
  }

  async deleteCheckpoints(workflowID: string, startStep: number, beforeCommit?: () => Promise<void>): Promise<void> {
    await this.#knexDB.transaction(async (client) => {
      await client<transaction_completion>('transaction_completion')
        .withSchema('dbos')
        .where('workflow_id', checkpointWorkflowID(workflowID))
        .where('function_num', '>=', startStep)
        .delete();
      await beforeCommit?.();
    });
  }

  async #checkExecution(
    workflowID: string,
    stepID: number,
  ): Promise<{ output: string | null } | { error: string } | undefined> {
    const result = await this.#knexDB<transaction_completion>('transaction_completion')
      .withSchema('dbos')
      .select('output', 'error')
      .where({
        workflow_id: checkpointWorkflowID(workflowID),
        function_num: stepID,
      })
      .first();
    if (result === undefined) {
      return undefined;
    }
    const { output, error } = result;
    return error !== null ? { error } : { output };
  }

  async #recordError(workflowID: string, stepID: number, error: string): Promise<void> {
    await this.#knexDB.transaction(async (client) => {
      const rows = await client<transaction_completion>('transaction_completion')
        .withSchema('dbos')
        .insert({
          workflow_id: checkpointWorkflowID(workflowID),
          function_num: stepID,
          error,
        })
        .onConflict(['workflow_id', 'function_num'])
        .ignore()
        .returning('workflow_id');
      if (rows.length === 0) {
        throw new DBOSStepAlreadyRecordedError(workflowID, stepID);
      }
      // Holding this step's row, so a later owner's insert waits on our commit.
      await assertStillOwnsWorkflow(workflowID);
    });
  }

  static async #recordOutput(
    client: Knex.Transaction,
    workflowID: string,
    stepID: number,
    output: string | null,
  ): Promise<void> {
    const rows = await client<transaction_completion>('transaction_completion')
      .withSchema('dbos')
      .insert({
        workflow_id: checkpointWorkflowID(workflowID),
        function_num: stepID,
        output,
      })
      .onConflict(['workflow_id', 'function_num'])
      .ignore()
      .returning('workflow_id');
    if (rows.length === 0) {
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
      checkExecution: () => this.#checkExecution(workflowID!, stepID!),
      recordError: (error) => this.#recordError(workflowID!, stepID!, error),
      attempt: (body, forbidRetry, reportSessionError) =>
        this.#knexDB.transaction<Return>(
          async (client) => {
            // knex calls this even when BEGIN failed, so the user function must not run in an already-ended transaction.
            if (client.isCompleted()) throw new Error('The transaction failed to begin');
            // A commit by user code may have landed without its output, so the attempt must not be retried.
            const userClient = reportUserCommit(client, forbidRetry);
            // The transaction's client hands back its own pg connection, which reports errors between queries as events.
            const txClient = client.client as { acquireConnection(): Promise<EventEmitter> };
            const connection = await txClient.acquireConnection();
            connection.on('error', reportSessionError);
            try {
              return await body(async () => {
                // execute user's transaction function
                const result = await asyncLocalCtx.run({ client: userClient, owner: this }, async () => {
                  return await func.call(target, ...args);
                });

                // save the output of read/write transactions
                if (saveResults) {
                  await KnexTransactionHandler.#recordOutput(client, workflowID, stepID!, SuperJSON.stringify(result));
                }

                return result;
              });
            } finally {
              connection.removeListener('error', reportSessionError);
            }
          },
          { isolationLevel: config?.isolationLevel, readOnly: config?.readOnly },
        ),
      isDriverRetriable: isKnexAcquireTimeout,
      isDriverNonRetriable: isKnexQueryTimeout,
    });
  }
}

function isKnex(value: Knex | Knex.Config): value is Knex {
  return 'raw' in value;
}

export class KnexDataSource implements DBOSDataSource<TransactionConfig> {
  static #getClient(p?: KnexTransactionHandler) {
    if (!DBOS.isInTransaction()) {
      throw new Error('invalid use of KnexDataSource.client outside of a DBOS transaction.');
    }
    const ctx = asyncLocalCtx.getStore();
    if (!ctx) {
      throw new Error('invalid use of KnexDataSource.client outside of a DBOS transaction.');
    }
    if (p && p !== ctx.owner) throw new Error('Request of `KnexDataSource.client` from the wrong object.');
    return ctx.client;
  }

  static get client(): Knex.Transaction {
    return KnexDataSource.#getClient(undefined);
  }

  get client(): Knex.Transaction {
    return KnexDataSource.#getClient(this.#provider);
  }

  /**
   * Create or migrate the DBOS transaction schema, typically with a privileged role,
   * optionally granting `applicationRole` the minimal permissions to use it.
   */
  static async initializeDBOSSchema(
    knexOrConfig: Knex.Config,
    schemaName: string = 'dbos',
    options: { applicationRole?: string } = {},
  ) {
    if (isKnex(knexOrConfig)) {
      await $initSchema(knexOrConfig);
    } else {
      const knexDB = knex(knexOrConfig);
      try {
        await $initSchema(knexDB);
      } finally {
        await knexDB.destroy();
      }
    }

    async function $initSchema(knexDB: Knex) {
      await knexDB.transaction((trx) =>
        initializeDataSourceSchemaPG(knexExecutor(trx), schemaName, options.applicationRole),
      );
    }
  }

  static async uninitializeDBOSSchema(knexOrConfig: Knex.Config, schemaName: string = 'dbos') {
    if (isKnex(knexOrConfig)) {
      await $uninitSchema(knexOrConfig);
    } else {
      const knexDB = knex(knexOrConfig);
      try {
        await $uninitSchema(knexDB);
      } finally {
        await knexDB.destroy();
      }
    }

    async function $uninitSchema(knexDB: Knex) {
      await knexDB.raw(
        `DROP TABLE IF EXISTS "${schemaName}".transaction_completion; DROP SCHEMA IF EXISTS "${schemaName}" CASCADE;`,
      );
    }
  }

  #provider: KnexTransactionHandler;

  constructor(
    readonly name: string,
    config: Knex.Config,
    schemaName: string = 'dbos',
    options: DataSourceMigrationOptions = {},
  ) {
    this.#provider = new KnexTransactionHandler(name, config, schemaName, options);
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
