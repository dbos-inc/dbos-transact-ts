// using https://github.com/porsager/postgres

import postgres, { type Sql } from 'postgres';
import { DBOS, FunctionName } from '@dbos-inc/dbos-sdk';
import {
  type DataSourceTransactionHandler,
  DBOSStepAlreadyRecordedError,
  assertStillOwnsWorkflow,
  checkpointWorkflowID,
  registerTransaction,
  runTransaction,
  PGIsolationLevel as IsolationLevel,
  PGTransactionConfig,
  DBOSDataSource,
  registerDataSource,
  DataSourceMigrationOptions,
  DataSourceSQLExecutor,
  initializeDataSourceSchemaPG,
  migrateDataSourcePG,
  verifyDataSourcePG,
  runDataSourceTransaction,
} from '@dbos-inc/dbos-sdk/datasource';
import { AsyncLocalStorage } from 'node:async_hooks';
import { SuperJSON } from 'superjson';

interface PostgresTransactionOptions extends PGTransactionConfig {
  name?: string;
}

export { IsolationLevel, PostgresTransactionOptions };

interface PostgresDataSourceContext {
  client: postgres.TransactionSql;
  owner: PostgresTransactionHandler;
}

// eslint-disable-next-line @typescript-eslint/no-empty-object-type
type Options = postgres.Options<{}>;

const asyncLocalCtx = new AsyncLocalStorage<PostgresDataSourceContext>();

// How long shutdown waits for in-flight queries before closing the connections under them.
const DESTROY_TIMEOUT_SEC = 5;

// postgres.js codes for a connection that failed or dropped; CONNECTION_ENDED and CONNECTION_DESTROYED mean `sql.end()`.
const POSTGRES_JS_CONNECTION_LOST = new Set(['CONNECT_TIMEOUT', 'CONNECTION_CLOSED']);

function isPostgresJsConnectionLost(error: unknown): boolean {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === 'string' && POSTGRES_JS_CONNECTION_LOST.has(code);
}

// postgres.js defines `query` on every error a query rejects with, socket errors included.
function isPostgresJsQueryError(error: unknown): boolean {
  return !!error && typeof error === 'object' && 'query' in error;
}

// The transaction client's methods that run queries; its other members, such as `typed`, only build values.
const QUERY_METHODS = new Set<PropertyKey>(['unsafe', 'file', 'notify', 'savepoint']);

// `sql.begin` gives up on a lost connection without waiting for its callback, whose later queries would reach the
// reused connection; once the transaction has ended, its client refuses them instead.
function fenceTransactionClient(client: postgres.TransactionSql, isOpen: () => boolean): postgres.TransactionSql {
  const ended = () => new Error('This transaction has already ended; its connection was lost');
  const check = () => {
    if (!isOpen()) throw ended();
  };
  // postgres.js sends a query only once it is awaited, so a query made earlier is checked again then.
  const fenceQuery = (result: unknown) => {
    const query = result as { handler?: unknown; reject?: unknown } | null;
    if (query && typeof query.handler === 'function' && typeof query.reject === 'function') {
      const send = query.handler as ((q: unknown) => unknown) & { debug?: unknown };
      const reject = query.reject as (error: Error) => void;
      const fenced = (q: unknown) => (isOpen() ? send(q) : reject(ended()));
      query.handler = Object.assign(fenced, { debug: send.debug });
    }
    return result;
  };
  // A savepoint hands its callback a client of its own, which needs the same fence.
  const fenceCallbacks = (args: unknown[]) =>
    args.map((arg) =>
      typeof arg === 'function'
        ? (sql: postgres.TransactionSql) =>
            (arg as (sql: postgres.TransactionSql) => unknown)(fenceTransactionClient(sql, isOpen))
        : arg,
    );
  return new Proxy(client, {
    apply(target, thisArg, args: unknown[]) {
      check();
      return fenceQuery(Reflect.apply(target, thisArg, args));
    },
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver) as unknown;
      if (typeof value !== 'function' || !QUERY_METHODS.has(prop)) return value;
      return (...args: unknown[]) => {
        check();
        return fenceQuery(Reflect.apply(value, target, prop === 'savepoint' ? fenceCallbacks(args) : args));
      };
    },
  });
}

function sqlExecutor(sql: Sql | postgres.TransactionSql): DataSourceSQLExecutor {
  return async (text) => await sql.unsafe(text);
}

class PostgresTransactionHandler implements DataSourceTransactionHandler {
  #dbField: Sql | undefined;
  readonly schemaName: string;

  constructor(
    readonly name: string,
    private readonly options: Options = {},
    schemaName: string = 'dbos',
    private readonly migrationOptions: DataSourceMigrationOptions = {},
  ) {
    this.schemaName = schemaName;
  }

  async initialize(): Promise<void> {
    const db = this.#dbField;
    this.#dbField = postgres(this.options);
    await db?.end();

    if (this.migrationOptions.runMigrations === false) {
      await verifyDataSourcePG(sqlExecutor(this.#dbField), this.schemaName, this.name);
      return;
    }

    try {
      await this.#dbField.begin((client) => migrateDataSourcePG(sqlExecutor(client), this.schemaName));
    } catch (err) {
      throw new Error(
        `In initialization of 'PostgresDataSource' ${this.name}: The '${this.schemaName}' transaction schema could not be migrated: ${(err as Error).message}. This should be added to your database migrations.
          See: https://docs.dbos.dev/typescript/tutorials/transaction-tutorial#installing-the-dbos-schema`,
      );
    }
  }

  async destroy(): Promise<void> {
    const db = this.#dbField;
    this.#dbField = undefined;
    // Bounded, as a query on a connection lost inside `sql.begin` can stay pending and hold `end()` forever.
    await db?.end({ timeout: DESTROY_TIMEOUT_SEC });
  }

  get #db(): Sql {
    if (!this.#dbField) {
      throw new Error(`DataSource ${this.name} is not initialized.`);
    }
    return this.#dbField;
  }

  async deleteCheckpoints(workflowID: string, startStep: number, beforeCommit?: () => Promise<void>): Promise<void> {
    await this.#db.begin(async (client) => {
      await client/*sql*/ `
        DELETE FROM ${client(this.schemaName)}.transaction_completion
        WHERE workflow_id = ${checkpointWorkflowID(workflowID)} AND function_num >= ${startStep}`;
      await beforeCommit?.();
    });
  }

  async #checkExecution(
    workflowID: string,
    stepID: number,
  ): Promise<{ output: string | null } | { error: string } | undefined> {
    type Result = { output: string | null; error: string | null };
    const result = await this.#db<Result[]>/*sql*/ `
      SELECT output, error FROM ${this.#db(this.schemaName)}.transaction_completion
      WHERE workflow_id = ${checkpointWorkflowID(workflowID)} AND function_num = ${stepID}`;
    if (result.length === 0) {
      return undefined;
    }
    const { output, error } = result[0];
    return error !== null ? { error } : { output };
  }

  static async #recordOutput(
    client: postgres.TransactionSql,
    workflowID: string,
    stepID: number,
    output: string | null,
    schemaName: string,
  ): Promise<void> {
    const rows = await client/*sql*/ `
      INSERT INTO ${client(schemaName)}.transaction_completion (workflow_id, function_num, output)
      VALUES (${checkpointWorkflowID(workflowID)}, ${stepID}, ${output})
      ON CONFLICT (workflow_id, function_num) DO NOTHING
      RETURNING workflow_id`;
    if (rows.length === 0) {
      throw new DBOSStepAlreadyRecordedError(workflowID, stepID);
    }
    // Holding this step's row, so a later owner's insert waits on our commit.
    await assertStillOwnsWorkflow(workflowID);
  }

  async #recordError(workflowID: string, stepID: number, error: string): Promise<void> {
    const rows = await this.#db/*sql*/ `
      INSERT INTO ${this.#db(this.schemaName)}.transaction_completion (workflow_id, function_num, error)
      VALUES (${checkpointWorkflowID(workflowID)}, ${stepID}, ${error})
      ON CONFLICT (workflow_id, function_num) DO NOTHING
      RETURNING workflow_id`;
    if (rows.length === 0) {
      throw new DBOSStepAlreadyRecordedError(workflowID, stepID);
    }
  }

  async invokeTransactionFunction<This, Args extends unknown[], Return>(
    config: PostgresTransactionOptions | undefined,
    target: This,
    func: (this: This, ...args: Args) => Promise<Return>,
    ...args: Args
  ): Promise<Return> {
    const workflowID = DBOS.workflowID;
    const stepID = DBOS.stepID;
    if (workflowID !== undefined && stepID === undefined) {
      throw new Error('DBOS.stepID is undefined inside a workflow.');
    }

    const isolationLevel = config?.isolationLevel ? `ISOLATION LEVEL ${config.isolationLevel}` : '';
    const readOnly = config?.readOnly ?? false;
    const accessMode = config?.readOnly === undefined ? '' : readOnly ? 'READ ONLY' : 'READ WRITE';
    const saveResults = !readOnly && workflowID !== undefined;

    return await runDataSourceTransaction<Return>({
      workflowID,
      stepID,
      saveResults,
      readOnly,
      checkExecution: () => this.#checkExecution(workflowID!, stepID!),
      recordError: (error) => this.#recordError(workflowID!, stepID!, error),
      attempt: async (body) => {
        let open = true;
        try {
          const result = await this.#db.begin<Return>(`${isolationLevel} ${accessMode}`, (rawClient) => {
            const client = fenceTransactionClient(rawClient, () => open);
            const work = body(async () => {
              // execute user's transaction function
              const result = await asyncLocalCtx.run({ client, owner: this }, async () => {
                return await func.call(target, ...args);
              });

              // save the output of read/write transactions
              if (saveResults) {
                await PostgresTransactionHandler.#recordOutput(
                  client,
                  workflowID,
                  stepID!,
                  SuperJSON.stringify(result),
                  this.schemaName,
                );
              }

              return result;
            });
            // Once `begin` has given up, settling would make it send COMMIT or ROLLBACK to the lost connection, which
            // postgres.js buffers and replays ahead of its next handshake; so an abandoned callback never settles.
            return work.then(
              (value) => (open ? value : new Promise<never>(() => {})),
              (error: unknown) => {
                if (open) throw error;
                return new Promise<never>(() => {});
              },
            );
          });
          return result as Return;
        } finally {
          open = false;
        }
      },
      isDriverRetriable: isPostgresJsConnectionLost,
      isDriverQueryError: isPostgresJsQueryError,
    });
  }
}

export class PostgresDataSource implements DBOSDataSource<PostgresTransactionOptions> {
  static #getClient(p?: PostgresTransactionHandler): postgres.TransactionSql {
    if (!DBOS.isInTransaction()) {
      throw new Error('Invalid use of PostgresDataSource.client outside of a DBOS transaction.');
    }
    const ctx = asyncLocalCtx.getStore();
    if (!ctx) {
      throw new Error('Invalid use of PostgresDataSource.client outside of a DBOS transaction.');
    }
    if (p && p !== ctx.owner) {
      throw new Error('Invalid retrieval of `PostgresDataSource.client` from the wrong instance.');
    }
    return ctx.client;
  }

  static get client() {
    return PostgresDataSource.#getClient(undefined);
  }

  get client() {
    return PostgresDataSource.#getClient(this.#provider);
  }

  /**
   * Create or migrate the DBOS transaction schema, typically with a privileged role,
   * optionally granting `applicationRole` the minimal permissions to use it.
   */
  static async initializeDBOSSchema(
    options: Options = {},
    schemaName: string = 'dbos',
    initOptions: { applicationRole?: string } = {},
  ): Promise<void> {
    const pg = postgres({ ...options, onnotice: () => {} });
    try {
      await pg.begin((client) =>
        initializeDataSourceSchemaPG(sqlExecutor(client), schemaName, initOptions.applicationRole),
      );
    } finally {
      await pg.end();
    }
  }

  #provider: PostgresTransactionHandler;

  constructor(
    readonly name: string,
    options: Options = {},
    schemaName: string = 'dbos',
    migrationOptions: DataSourceMigrationOptions = {},
  ) {
    this.#provider = new PostgresTransactionHandler(name, options, schemaName, migrationOptions);
    registerDataSource(this.#provider);
  }

  async runTransaction<T>(func: () => Promise<T>, config?: PostgresTransactionOptions) {
    return await runTransaction(func, config?.name ?? func.name, { dsName: this.name, config });
  }

  registerTransaction<This, Args extends unknown[], Return>(
    func: (this: This, ...args: Args) => Promise<Return>,
    config?: PostgresTransactionOptions & FunctionName,
  ): (this: This, ...args: Args) => Promise<Return> {
    return registerTransaction(this.name, func, config);
  }

  transaction(config?: PostgresTransactionOptions) {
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
