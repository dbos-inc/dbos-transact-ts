import {
  createSystemDatabase,
  type SystemDatabase,
  type DuplicationPolicy,
  type WorkflowStatusInternal,
  type WorkflowScheduleInternal,
  type WorkflowScheduleUpdate,
  type VersionInfo,
  type ApplicationRowCounts,
  type DebounceParams,
  type DebounceResult,
  type SystemDatabaseStoredResult,
  DBOS_FUNCNAME_READSTREAM,
  DEFAULT_POOL_SIZE,
} from './system_database';

import { DLogger, GlobalLogger } from './telemetry/logs';
import {
  type GetWorkflowsInput,
  type StepInfo,
  type ListWorkflowStepsOptions,
  type WorkflowHandle,
  WorkflowSerializationFormat,
  type WorkflowStatus,
} from './workflow';
import { buildEnqueueStatus, type EnqueueWorkflowOptions } from './enqueue_options';
import {
  type GetEventOptions,
  type GetResultOptions,
  type WorkflowHandleGetResultOptions,
  type WaitFirstOptions,
  type WaitAllOptions,
  type SetWorkflowDelayOptions,
  type CancelWorkflowsOptions,
  type ReadStreamOptions,
  type ShardKeyOptions,
  type StoreExternalObjectOptions,
  resolvePollingIntervalMs,
  resolveTimeoutSeconds,
  resolveDelayEpochMS,
  resolveStreamOffset,
  resolveStreamPollingIntervalMs,
  resolveStreamTimeoutMS,
  ReadStreamOffsetOptions,
} from './dbos';
import { readStreamCore, readStreamOffsetCore } from './streams';
import { runWithAbortableDbRetries } from './context';
import { DBOSJSON, DBOSSerializer, deserializeValue, serializeValue } from './serialization';
import {
  forkWorkflow,
  getWorkflow,
  listQueuedWorkflows,
  listWorkflows,
  listWorkflowSteps,
  rewindWorkflow,
  toWorkflowStatus,
} from './workflow_management';
import { DBOSExecutor } from './dbos-executor';
import {
  DBOSAwaitedWorkflowCancelledError,
  DBOSAwaitedWorkflowExceededMaxRecoveryAttempts,
  DBOSError,
  DBOSInvalidWorkflowTransitionError,
  DBOSQueueDuplicatedError,
  DBOSExternalStoreNotConfiguredError,
} from './error';
import * as enterprise from './enterprise';
import { checkExternalStores, type ExternalObjectRef, type ExternalStore } from './external_storage';
import { ARCHIVE_SHARDED_REFUSED, importArchivedWorkflow, type WorkflowArchive } from './workflow_archive';
import { ClientBase, Pool } from 'pg';
import { randomUUID } from 'node:crypto';
import {
  type WorkflowSchedule,
  toWorkflowSchedule,
  createScheduleId,
  ScheduleOptions,
  triggerSchedule,
  backfillSchedule,
  scheduleShardKey,
} from './scheduler/scheduler';
import { bindShardKeys, validateShardKey } from './shard_keys';
import { validateCrontab, validateTimezone } from './scheduler/crontab';
import { logQueue, RegisterQueueOptions, WorkflowQueue } from './wfqueue';

/**
 * Options for the `enqueue` methods of the DBOSClient: the options of `DBOS.enqueueWorkflowWithOptions`,
 * plus how to handle a deduplication collision.
 */
export interface ClientEnqueueOptions extends EnqueueWorkflowOptions {
  /**
   * How to handle a collision with another workflow that has the same `deduplicationID`
   * on the same queue, in any partition.
   *   `'reject'` (default): throw `DBOSQueueDuplicatedError`.
   *   `'return-existing'`: return a handle to the existing workflow instead of throwing.
   *     Requires `deduplicationID`. Arguments passed by the colliding caller are discarded
   *     and the handle resolves with the original workflow's result.
   */
  duplicationPolicy?: DuplicationPolicy;
}

/**
 * Options for `DBOSClient.storeExternalObject`, which must name the owner workflow.
 */
export interface ClientStoreExternalObjectOptions extends Omit<StoreExternalObjectOptions, 'cache'> {
  ownerWorkflowID: string;
}

/**
 * Options for client send
 */
interface ClientSendOptions {
  /**
   * Serialization to use for sent message
   *   Default is to use the serialization for TS/JS, as this is the most flexible
   *   If `portable_json` is specified, a more limited JSON serialization is used,
   *     allowing cross-language message sends
   */
  serializationType?: WorkflowSerializationFormat;
  /** The destination's shard key; required on a sharded system database. */
  shardKey?: string;
}

/**
 * Options for a `DBOSClient` wait that its caller may give up on.
 */
export interface ClientWaitOptions {
  /**
   * Stops the wait when aborted: it stops polling the system database and rejects with the
   * signal's reason. Pass `AbortSignal.timeout(ms)` to give up after a time, or combine signals
   * with `AbortSignal.any`.
   */
  signal?: AbortSignal;
}

/**
 * Options for `DBOSClient.getResult`.
 */
export interface ClientGetResultOptions extends GetResultOptions, ClientWaitOptions {}

/**
 * Options for `DBOSClient.getEvent`.
 */
export interface ClientGetEventOptions extends GetEventOptions, ClientWaitOptions {}

/**
 * How long `DBOSClient.waitFirst` and `waitAll` wait. Their timeout aborts the wait as
 * `AbortSignal.timeout` would, rejecting with a `DOMException` named `TimeoutError`.
 */
interface ClientWaitTimeoutOptions extends ClientWaitOptions {
  /** Timeout in seconds, after which the wait rejects with a `TimeoutError` */
  timeoutSeconds?: number;
  /** Absolute deadline as a UNIX epoch timestamp in milliseconds, after which the wait rejects with a `TimeoutError` */
  deadlineEpochMS?: number;
}

/**
 * Options for `DBOSClient.waitFirst`.
 */
export interface ClientWaitFirstOptions extends WaitFirstOptions, ClientWaitTimeoutOptions {}

/**
 * Options for `DBOSClient.waitAll`.
 */
export interface ClientWaitAllOptions extends WaitAllOptions, ClientWaitTimeoutOptions {}

/**
 * Options for `DBOSClient.readStream`.
 */
export interface ClientReadStreamOptions extends ReadStreamOptions, ClientWaitOptions {}

/**
 * Options for `DBOSClient.readStreamOffset`.
 */
export interface ClientReadStreamOffsetOptions extends ReadStreamOffsetOptions, ClientWaitOptions {}

/**
 * Run a system database wait that the caller's `signal`, or a timeout of `timeoutMS`, may abort. Once
 * aborted, the wait rejects with the signal's reason (a `TimeoutError` for the timeout), and a lost
 * database connection is not retried.
 */
async function abortableWait<T>(
  options: { signal?: AbortSignal; timeoutMS?: number },
  wait: (signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  const { signal: callerSignal, timeoutMS } = options;
  if (callerSignal === undefined && timeoutMS === undefined) return await wait(undefined);
  callerSignal?.throwIfAborted();
  // One signal for both, with its listener and timer cleared once the wait ends, so a long-lived
  // caller signal does not collect listeners.
  const controller = new AbortController();
  const signal = controller.signal;
  const onAbort = () => controller.abort(callerSignal!.reason);
  callerSignal?.addEventListener('abort', onAbort, { once: true });
  const timer =
    timeoutMS === undefined
      ? undefined
      : setTimeout(
          () => controller.abort(new DOMException('The operation was aborted due to timeout', 'TimeoutError')),
          timeoutMS,
        );
  try {
    return await runWithAbortableDbRetries(signal, () => wait(signal));
  } catch (e) {
    // A wait cut short reports why, not whichever database error it was retrying.
    if (signal.aborted) throw signal.reason;
    throw e;
  } finally {
    clearTimeout(timer);
    callerSignal?.removeEventListener('abort', onAbort);
  }
}

/** The milliseconds until a wait's timeout or deadline, if it has one. */
function waitTimeoutMS(options: ClientWaitTimeoutOptions): number | undefined {
  const timeoutSeconds = resolveTimeoutSeconds(options);
  return timeoutSeconds === undefined ? undefined : timeoutSeconds * 1000;
}

/** A finished workflow's result, or the error it ended with. */
async function reviveClientResult<R>(
  workflowID: string,
  res: SystemDatabaseStoredResult,
  serializer: DBOSSerializer,
): Promise<R> {
  if (res.cancelled) {
    throw new DBOSAwaitedWorkflowCancelledError(workflowID);
  }
  if (res.maxRecoveryAttemptsExceeded) {
    throw new DBOSAwaitedWorkflowExceededMaxRecoveryAttempts(workflowID);
  }
  return await DBOSExecutor.reviveResultOrError<R>(res, serializer);
}

export class ClientHandle<R> implements WorkflowHandle<R> {
  constructor(
    readonly systemDatabase: SystemDatabase,
    readonly workflowID: string,
    readonly shardKey?: string,
  ) {}

  async getStatus(): Promise<WorkflowStatus | null> {
    const status = await bindShardKeys([[this.workflowID, this.shardKey]], () =>
      this.systemDatabase.getWorkflowStatus(this.workflowID),
    );
    return status ? toWorkflowStatus(status, this.systemDatabase.serializer) : null;
  }

  async getResult(options?: WorkflowHandleGetResultOptions): Promise<R> {
    if (options?.suspend) throw new DBOSError('A DBOSClient handle cannot suspend');
    const pollingIntervalMs = resolvePollingIntervalMs(options);
    const res = await bindShardKeys([[this.workflowID, this.shardKey]], () =>
      this.systemDatabase.awaitWorkflowResult(this.workflowID, undefined, undefined, undefined, pollingIntervalMs),
    );
    return await reviveClientResult<R>(this.workflowID, res!, this.systemDatabase.serializer);
  }
}

/**
 * DBOSClient is the main entry point for interacting with the DBOS system.
 */
export class DBOSClient {
  private readonly logger: GlobalLogger;
  private readonly systemDatabase: SystemDatabase;
  #externalStorage: enterprise.ExternalStorage | undefined = undefined;
  #workflowArchive: WorkflowArchive | undefined = undefined;

  private constructor(
    systemDatabaseUrl: string,
    systemDatabasePool: Pool | undefined,
    readonly serializer: DBOSSerializer,
    systemDatabaseSchemaName?: string,
    systemDatabasePoolSize?: number,
    systemDatabasePollingConcurrency?: number,
    logger?: DLogger,
    applicationName?: string,
    observabilityQueryTimeoutMs?: number,
    systemDatabaseIdleTransactionTimeoutMs?: number,
    sharding?: boolean,
  ) {
    this.logger = new GlobalLogger(undefined, logger ? { logger } : undefined);
    this.systemDatabase = createSystemDatabase({
      systemDatabaseUrl,
      logger: this.logger,
      serializer,
      sysDbPoolSize: systemDatabasePoolSize ?? DEFAULT_POOL_SIZE,
      systemDatabasePool,
      schemaName: systemDatabaseSchemaName,
      // The client does not run a background notifications listener
      useListenNotify: false,
      pollingConcurrency: systemDatabasePollingConcurrency,
      appName: applicationName,
      observabilityQueryTimeoutMs,
      idleTransactionTimeoutMs: systemDatabaseIdleTransactionTimeoutMs,
      sharding,
    });
  }

  /**
   * Creates a new instance of the DBOSClient.
   * @param systemDatabaseUrl - The connection string for the system database. This should include the hostname, port, username, password, and database name.
   * @param systemDatabasePool - An optional pre-configured connection pool to use for the system database. DBOS uses this pool instead of its own; its configuration is your responsibility. We recommend attaching error handlers to it so connection failures are handled.
   * @param serializer - An optional serializer for workflow inputs and outputs. Defaults to JSON serialization.
   * @param systemDatabaseSchemaName - An optional schema name for the system database. Defaults to `dbos`.
   * @param systemDatabasePoolSize - An optional maximum size for the system database connection pool. Defaults to {@link DEFAULT_POOL_SIZE}.
   * @param systemDatabasePollingConcurrency - An optional maximum number of concurrent polling operations. Defaults to half the pool size (minimum 1).
   * @param logger - An optional custom logger to which the client directs all its logging, replacing the built-in console logger.
   * @param applicationName - The application this client acts on behalf of. Always set this when several applications share this system database, so workflows, schedules, and queues created by this client are owned by that application.
   * @param observabilityQueryTimeoutMs - An optional statement timeout, in milliseconds, for read-only observability queries against the system database. Defaults to 30000. Set to 0 or less to disable the cap.
   * @param systemDatabaseIdleTransactionTimeoutMs - An optional PostgreSQL `idle_in_transaction_session_timeout`, in milliseconds, for connections of the system database pool the client creates. Defaults to 60000. Set to 0 or less to leave the server's setting in place. Not applied to a custom `systemDatabasePool`.
   * @param sharding - Whether the system database is sharded (requires @dbos-inc/dbos-enterprise). Defaults to false.
   * @param externalStores - The object stores for `storeExternalObject` and `loadExternalObject`, matching the application's. If there are multiple, `storeExternalObject` must specify one with `storeID`. Requires Transact Enterprise.
   * @param workflowArchive - The application's workflow archive, if it has one.
   * @returns A Promise that resolves with the DBOSClient instance.
   */
  static async create({
    systemDatabaseUrl,
    systemDatabasePool,
    serializer,
    systemDatabaseSchemaName,
    systemDatabasePoolSize,
    systemDatabasePollingConcurrency,
    logger,
    applicationName,
    observabilityQueryTimeoutMs,
    systemDatabaseIdleTransactionTimeoutMs,
    sharding,
    externalStores,
    workflowArchive,
  }: {
    systemDatabaseUrl: string;
    systemDatabasePool?: Pool;
    serializer?: DBOSSerializer;
    systemDatabaseSchemaName?: string;
    systemDatabasePoolSize?: number;
    systemDatabasePollingConcurrency?: number;
    logger?: DLogger;
    applicationName?: string;
    observabilityQueryTimeoutMs?: number;
    systemDatabaseIdleTransactionTimeoutMs?: number;
    sharding?: boolean;
    externalStores?: ExternalStore[];
    workflowArchive?: WorkflowArchive;
  }): Promise<DBOSClient> {
    const stores = checkExternalStores(externalStores);
    // Refused before connecting, as DBOS refuses it at launch.
    if (sharding && workflowArchive !== undefined) {
      throw new DBOSError(ARCHIVE_SHARDED_REFUSED);
    }
    // Loaded before any connection exists, so a missing package leaves nothing to clean up.
    const ExternalStorage =
      stores.length > 0 ? enterprise.load(enterprise.EXTERNAL_STORAGE.description).ExternalStorage : undefined;
    const client = new DBOSClient(
      systemDatabaseUrl,
      systemDatabasePool,
      serializer ?? DBOSJSON,
      systemDatabaseSchemaName,
      systemDatabasePoolSize,
      systemDatabasePollingConcurrency,
      logger,
      applicationName,
      observabilityQueryTimeoutMs,
      systemDatabaseIdleTransactionTimeoutMs,
      sharding,
    );
    if (ExternalStorage !== undefined) {
      client.#externalStorage = new ExternalStorage(client.systemDatabase, { stores, serializer: client.serializer });
    }
    try {
      // Unkeyed statements on a sharded schema would read and write across every tenant's rows.
      await client.systemDatabase.checkShardedSchema();
      if (workflowArchive !== undefined && (await client.systemDatabase.isCockroach())) {
        throw new DBOSError('Workflow archiving is not supported on CockroachDB');
      }
    } catch (e) {
      await client.destroy();
      throw e;
    }
    // Cancels through the client queue their workflows for the application's archiver.
    client.systemDatabase.archiveCompletions = workflowArchive !== undefined;
    client.#workflowArchive = workflowArchive;
    return client;
  }

  /** The application this client acts on behalf of; undefined if it writes unclaimed rows. */
  get applicationName(): string | undefined {
    return this.systemDatabase.appName;
  }

  /**
   * Releases the resources this client holds. Call it when the client is no longer needed.
   * The system database pool is closed only if this client created it.
   * @returns A Promise that resolves when the client has been torn down.
   */
  async destroy() {
    await this.systemDatabase.destroy();
  }

  /**
   * Enqueues a workflow for execution.
   * @param options - Options for the enqueue operation, including queue name, workflow name, and other parameters.
   * @param args - Arguments to pass to the workflow upon execution.
   * @returns A Promise that resolves when enqueue is complete, providing a handle to the enqueued workflow.
   */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  async enqueue<T extends (...args: any[]) => Promise<any>>(
    options: ClientEnqueueOptions,
    ...args: Parameters<T>
  ): Promise<WorkflowHandle<Awaited<ReturnType<T>>>> {
    const internalStatus = await this.#buildEnqueueStatus(options, args);

    let finalID: string;
    if (options.duplicationPolicy === 'return-existing') {
      finalID = await this.#initSingletonWorkflow(internalStatus, options);
    } else {
      await this.systemDatabase.initWorkflowStatus(
        internalStatus,
        randomUUID(),
        undefined,
        options.workflowIDReusePolicy,
      );
      finalID = internalStatus.workflowUUID;
    }

    return new ClientHandle<Awaited<ReturnType<T>>>(this.systemDatabase, finalID, options.shardKey);
  }

  async #buildEnqueueStatus(
    options: ClientEnqueueOptions,
    args: unknown[],
    namedArgs?: { [key: string]: unknown },
    defaultSerializationType?: WorkflowSerializationFormat,
  ): Promise<WorkflowStatusInternal> {
    return await buildEnqueueStatus(
      // Fall back to the client's own application, if it was given one.
      { ...options, applicationName: options.applicationName ?? this.systemDatabase.appName },
      this.serializer,
      args,
      namedArgs,
      defaultSerializationType,
    );
  }

  /**
   * Enqueue a debounced workflow for `DebouncerClient`.
   * The debounce fields are stamped onto the built status here because they are
   * not part of the public enqueue API.
   * @internal
   */
  async enqueueDebounced(
    options: ClientEnqueueOptions,
    debounceDeadlineEpochMS: number | undefined,
    args: unknown[],
  ): Promise<string> {
    const internalStatus = await this.#buildEnqueueStatus(options, args);
    internalStatus.debounceDeadlineEpochMS = debounceDeadlineEpochMS;
    internalStatus.isDebounced = true;
    if (
      internalStatus.delayUntilEpochMS !== undefined &&
      debounceDeadlineEpochMS !== undefined &&
      debounceDeadlineEpochMS < internalStatus.delayUntilEpochMS
    ) {
      internalStatus.delayUntilEpochMS = debounceDeadlineEpochMS;
    }
    await this.systemDatabase.initWorkflowStatus(internalStatus, null);
    return internalStatus.workflowUUID;
  }

  /**
   * Extend an existing debounced DELAYED workflow, for `DebouncerClient`.
   * @internal
   */
  async debounceDelayedWorkflow(params: DebounceParams): Promise<DebounceResult> {
    return await this.systemDatabase.debounceDelayedWorkflow(params);
  }

  /**
   * Insert the workflow status row under the `'return-existing'` duplication policy: a retry
   * loop that catches `DBOSQueueDuplicatedError`, looks up the active workflow holding the
   * dedup slot, and returns its UUID. Falls back to retry if the slot was cleared between
   * INSERT and lookup (the prior workflow completed or was cancelled mid-flight).
   */
  async #initSingletonWorkflow(internalStatus: WorkflowStatusInternal, options: ClientEnqueueOptions): Promise<string> {
    if (!options.deduplicationID) {
      throw new DBOSInvalidWorkflowTransitionError("`duplicationPolicy: 'return-existing'` requires `deduplicationID`");
    }
    while (true) {
      try {
        await this.systemDatabase.initWorkflowStatus(
          internalStatus,
          randomUUID(),
          undefined,
          options.workflowIDReusePolicy,
        );
        return internalStatus.workflowUUID;
      } catch (e) {
        if (!(e instanceof DBOSQueueDuplicatedError)) throw e;
        const existingID = await this.systemDatabase.getDeduplicatedWorkflow(
          options.queueName,
          options.deduplicationID,
        );
        if (existingID) return existingID;
      }
    }
  }

  /**
   * Enqueues a workflow for execution, where the workflow function definition is not
   *   available and may be implemented in another language.
   * @param options - Options for the enqueue operation, including queue name, workflow name, and other parameters.
   * @param positionalArgs - Array of positional arguments to pass to the workflow upon execution.
   * @param namedArgs - Optional object containing named arguments for the target workflow (useful mainly for calling Python functions with kwargs)
   * @returns A Promise that resolves when enqueue is complete, providing a handle to the enqueued workflow.
   */
  async enqueuePortable<T = unknown>(
    options: ClientEnqueueOptions,
    positionalArgs: unknown[],
    namedArgs?: { [key: string]: unknown },
  ): Promise<WorkflowHandle<T>> {
    const internalStatus = await this.#buildEnqueueStatus(options, positionalArgs, namedArgs, 'portable');

    let finalID: string;
    if (options.duplicationPolicy === 'return-existing') {
      finalID = await this.#initSingletonWorkflow(internalStatus, options);
    } else {
      await this.systemDatabase.initWorkflowStatus(
        internalStatus,
        randomUUID(),
        undefined,
        options.workflowIDReusePolicy,
      );
      finalID = internalStatus.workflowUUID;
    }

    return new ClientHandle<T>(this.systemDatabase, finalID, options.shardKey);
  }

  /**
   * Enqueues a workflow within a transaction the caller owns, so the enqueue commits or rolls back with the
   * caller's own writes.
   *
   * `client` must be a `pg` client with an open transaction on the DBOS system database. The caller must commit
   * the transaction: the workflow does not exist, and the returned handle does not resolve, until the
   * transaction commits.
   *
   * @param client - A `pg` client with an open transaction on the system database.
   * @param options - Options for the enqueue operation, including queue name, workflow name, and other parameters.
   * @param args - Arguments to pass to the workflow upon execution.
   * @returns A Promise that resolves with a handle to the workflow, valid once the transaction commits.
   */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  async enqueueInTransaction<T extends (...args: any[]) => Promise<any>>(
    client: ClientBase,
    options: ClientEnqueueOptions,
    ...args: Parameters<T>
  ): Promise<WorkflowHandle<Awaited<ReturnType<T>>>> {
    const internalStatus = await this.#buildEnqueueStatus(options, args);
    const finalID = await this.#enqueueInTransaction(client, internalStatus, options);
    return new ClientHandle<Awaited<ReturnType<T>>>(this.systemDatabase, finalID, options.shardKey);
  }

  /**
   * Enqueues a workflow whose definition is not available and may be implemented in another language, within a
   * transaction the caller owns. See {@link enqueueInTransaction} for the transaction requirements.
   *
   * @param client - A `pg` client with an open transaction on the system database.
   * @param options - Options for the enqueue operation, including queue name, workflow name, and other parameters.
   * @param positionalArgs - Array of positional arguments to pass to the workflow upon execution.
   * @param namedArgs - Optional object containing named arguments for the target workflow (useful mainly for calling Python functions with kwargs)
   * @returns A Promise that resolves with a handle to the workflow, valid once the transaction commits.
   */
  async enqueuePortableInTransaction<T = unknown>(
    client: ClientBase,
    options: ClientEnqueueOptions,
    positionalArgs: unknown[],
    namedArgs?: { [key: string]: unknown },
  ): Promise<WorkflowHandle<T>> {
    const internalStatus = await this.#buildEnqueueStatus(options, positionalArgs, namedArgs, 'portable');
    const finalID = await this.#enqueueInTransaction(client, internalStatus, options);
    return new ClientHandle<T>(this.systemDatabase, finalID, options.shardKey);
  }

  async #enqueueInTransaction(
    client: ClientBase,
    internalStatus: WorkflowStatusInternal,
    options: ClientEnqueueOptions,
  ): Promise<string> {
    if (options.duplicationPolicy === 'return-existing') {
      // A unique violation aborts the caller's transaction, so recovering the existing ID would need a new one.
      throw new DBOSError("`duplicationPolicy: 'return-existing'` is not supported in a caller-owned transaction");
    }
    await this.systemDatabase.initWorkflowStatus(internalStatus, randomUUID(), client, options.workflowIDReusePolicy);
    return internalStatus.workflowUUID;
  }

  /**
   * Register a workflow queue and persist its configuration in the system
   * database. The returned queue's `set` methods write through this
   * client's database.
   *
   * Defaults `onConflict` to `'always_update'` because clients are not
   * associated with an application version.
   *
   * `applicationName` names the application that owns this queue and polls it,
   * defaulting to the client's own. Registering a queue already owned by a
   * different application throws.
   */
  async registerQueue(
    name: string,
    options: RegisterQueueOptions & { applicationName?: string } = {},
  ): Promise<WorkflowQueue> {
    const { onConflict = 'always_update', applicationName, ...params } = options;
    if (onConflict === 'update_if_latest_version') {
      throw new Error(
        "DBOSClient.registerQueue does not support onConflict='update_if_latest_version' " +
          'because clients are not associated with an application version. ' +
          "Use 'always_update' or 'never_update'.",
      );
    }
    WorkflowQueue.validateQueueRegistration(name, params);

    const updateExisting = onConflict === 'always_update';
    const record = { ...WorkflowQueue.recordFromParams(name, params), applicationName };
    const inserted = await this.systemDatabase.upsertQueue(record, updateExisting);

    const persisted = await this.systemDatabase.getQueue(name);
    if (persisted === null) {
      throw new Error(`Queue '${name}' missing from database after upsert`);
    }
    const queue = new WorkflowQueue(persisted, true, this.systemDatabase);
    if (inserted) {
      this.logger.info(`Registered new queue:`);
      logQueue(this.logger, queue);
    }
    return queue;
  }

  /** Retrieve a database-backed queue by name, or `null` if no row exists. */
  async retrieveQueue(name: string): Promise<WorkflowQueue | null> {
    const record = await this.systemDatabase.getQueue(name);
    return record === null ? null : new WorkflowQueue(record, true, this.systemDatabase);
  }

  /** Delete a database-backed queue. Pending workflows on it are unrecoverable. */
  async deleteQueue(name: string): Promise<void> {
    await this.systemDatabase.deleteQueue(name);
  }

  /**
   * List all database-backed queues registered in the system database. `applicationName`
   * lists only queues owned by these applications. By default, only lists this
   * application's queues.
   */
  async listQueues(applicationName?: string | string[]): Promise<WorkflowQueue[]> {
    const records = await this.systemDatabase.listQueues(applicationName);
    return records.map((record) => new WorkflowQueue(record, true, this.systemDatabase));
  }

  /**
   * Sends a message to a workflow, identified by destinationID.
   * @param destinationID - The ID of the destination workflow.
   * @param message - The message to send. This can be any serializable object.
   * @param topic - An optional topic to send the message to. If not provided, the default topic will be used.
   * @param idempotencyKey - An optional idempotency key to ensure that the message is only sent once per destination.
   * @returns A Promise that resolves when the message has been sent.
   */
  async send<T>(
    destinationID: string,
    message: T,
    topic?: string,
    idempotencyKey?: string,
    options?: ClientSendOptions,
  ): Promise<void> {
    const sermsg = await serializeValue(message, this.serializer, options?.serializationType);
    await this.systemDatabase.sendDirect(
      destinationID,
      sermsg.serializedValue,
      topic,
      sermsg.serialization,
      idempotencyKey,
      undefined,
      options?.shardKey,
    );
  }

  #externalStorageOrThrow(): enterprise.ExternalStorage {
    if (this.#externalStorage === undefined) {
      throw new DBOSExternalStoreNotConfiguredError(undefined, []);
    }
    return this.#externalStorage;
  }

  /**
   * Upload a value to an external store (if there are multiple, specify one with `storeID`) and return a ref to it.
   * A `Uint8Array` value, such as a `Buffer`, is stored as is, without serialization, which is fastest for large
   * objects, and loads as a `Buffer`.
   * @param value - The value to store
   * @param options - {@link ClientStoreExternalObjectOptions}, naming the workflow that owns the object
   * @returns A ref to pass to `loadExternalObject`, or to a workflow as an input
   */
  async storeExternalObject<T>(value: T, options: ClientStoreExternalObjectOptions): Promise<ExternalObjectRef<T>> {
    const storage = this.#externalStorageOrThrow();
    return (await bindShardKeys([[options.ownerWorkflowID, options.shardKey]], () =>
      storage.store(value, {
        ownerWorkflowID: options.ownerWorkflowID,
        serializationType: options.serializationType,
        key: options.key,
        storeID: options.storeID,
      }),
    )) as ExternalObjectRef<T>;
  }

  /**
   * Load the value an external object ref points to.
   * @param ref - A ref returned by `storeExternalObject`
   * @returns The stored value
   */
  async loadExternalObject<T>(ref: ExternalObjectRef<T>): Promise<T> {
    return (await this.#externalStorageOrThrow().get(ref)) as T;
  }

  /**
   * Sends a message to a workflow within a transaction the caller owns, so the message commits or rolls back
   * with the caller's own writes.
   *
   * `client` must be a `pg` client with an open transaction on the DBOS system database. The caller must commit
   * the transaction: the destination workflow cannot receive the message until the transaction commits.
   *
   * @param client - A `pg` client with an open transaction on the system database.
   * @param destinationID - The ID of the destination workflow.
   * @param message - The message to send. This can be any serializable object.
   * @param topic - An optional topic to send the message to. If not provided, the default topic will be used.
   * @param idempotencyKey - An optional idempotency key to ensure that the message is only sent once per destination.
   * @returns A Promise that resolves when the message has been written to the caller's transaction.
   */
  async sendInTransaction<T>(
    client: ClientBase,
    destinationID: string,
    message: T,
    topic?: string,
    idempotencyKey?: string,
    options?: ClientSendOptions,
  ): Promise<void> {
    const sermsg = await serializeValue(message, this.serializer, options?.serializationType);
    await this.systemDatabase.sendDirect(
      destinationID,
      sermsg.serializedValue,
      topic,
      sermsg.serialization,
      idempotencyKey,
      client,
      options?.shardKey,
    );
  }

  /**
   * Retrieves an event published by workflowID for a given key.
   * @param workflowID - The ID of the workflow that published the event.
   * @param key - The key associated with the event you want to retrieve.
   * @param options - {@link ClientGetEventOptions} controlling timeout or deadline (if neither is set, times out after 60 seconds),
   *   and a `signal` that stops the wait when aborted
   * @returns A Promise that resolves with the event payload, or `null` if it times out.
   */
  async getEvent<T>(workflowID: string, key: string, options?: number | ClientGetEventOptions): Promise<T | null> {
    const timeoutSeconds = resolveTimeoutSeconds(options);
    const pollingIntervalMs = resolvePollingIntervalMs(options);
    const shardKey = typeof options === 'object' ? options.shardKey : undefined;
    const evt = await abortableWait({ signal: typeof options === 'object' ? options.signal : undefined }, (signal) =>
      bindShardKeys([[workflowID, shardKey]], () =>
        this.systemDatabase.getEvent(workflowID, key, timeoutSeconds ?? 60, undefined, pollingIntervalMs, signal),
      ),
    );
    return (await deserializeValue(evt.serializedValue, evt.serialization, this.serializer)) as T;
  }

  /**
   * Waits for a workflow to finish and returns its result.
   * @param workflowID - The ID of the workflow to wait for.
   * @param options - {@link ClientGetResultOptions}: a timeout or deadline (by default, waits until the workflow
   *   finishes), a `signal` that stops the wait when aborted, the polling interval, and the workflow's shard key
   * @returns The workflow's return value, or `null` if it times out. Throws the workflow's error if it failed,
   *   and the signal's reason if aborted.
   */
  async getResult<T>(workflowID: string, options: ClientGetResultOptions = {}): Promise<T | null> {
    if (options.suspend) throw new DBOSError('A DBOSClient cannot suspend');
    validateShardKey(options.shardKey);
    const timeoutSeconds = resolveTimeoutSeconds(options);
    const pollingIntervalMs = resolvePollingIntervalMs(options);
    const res = await abortableWait({ signal: options.signal }, (signal) =>
      bindShardKeys([[workflowID, options.shardKey]], () =>
        this.systemDatabase.awaitWorkflowResult(
          workflowID,
          timeoutSeconds,
          undefined,
          undefined,
          pollingIntervalMs,
          undefined,
          signal,
        ),
      ),
    );
    if (res === undefined) return null; // Timed out
    return await reviveClientResult<T>(workflowID, res, this.systemDatabase.serializer);
  }

  /**
   * Retrieves a single workflow by its id.
   * @param workflowID - The ID of the workflow to retrieve.
   * @returns a WorkflowHandle that represents the retrieved workflow.
   */
  retrieveWorkflow<T = unknown>(workflowID: string, options?: ShardKeyOptions): WorkflowHandle<Awaited<T>> {
    validateShardKey(options?.shardKey);
    return new ClientHandle(this.systemDatabase, workflowID, options?.shardKey);
  }

  cancelWorkflow(workflowID: string, options?: CancelWorkflowsOptions): Promise<void> {
    return this.cancelWorkflows([workflowID], options);
  }

  async cancelWorkflows(workflowIDs: string[], options?: CancelWorkflowsOptions): Promise<void> {
    return await bindShardKeys(
      workflowIDs.map((wid) => [wid, options?.shardKey] as const),
      () => this.systemDatabase.cancelWorkflows(workflowIDs, options?.cancelChildren),
    );
  }

  async resumeWorkflow<T = unknown>(
    workflowID: string,
    options?: { queueName?: string; queuePartitionKey?: string; shardKey?: string },
  ): Promise<WorkflowHandle<Awaited<T>>> {
    const handles = await this.resumeWorkflows<T>([workflowID], options);
    return handles[0];
  }

  async resumeWorkflows<T = unknown>(
    workflowIDs: string[],
    options?: { queueName?: string; queuePartitionKey?: string; shardKey?: string },
  ): Promise<WorkflowHandle<Awaited<T>>[]> {
    await bindShardKeys(
      workflowIDs.map((wid) => [wid, options?.shardKey] as const),
      () => this.systemDatabase.resumeWorkflows(workflowIDs, options?.queueName, options?.queuePartitionKey),
    );
    return workflowIDs.map((wfid) => this.retrieveWorkflow<T>(wfid, { shardKey: options?.shardKey }));
  }

  async setWorkflowPriority(workflowID: string, priority: number, options?: ShardKeyOptions): Promise<void> {
    return await bindShardKeys([[workflowID, options?.shardKey]], () =>
      this.systemDatabase.setWorkflowPriority(workflowID, priority),
    );
  }

  async setWorkflowDelay(workflowID: string, options: number | SetWorkflowDelayOptions): Promise<void> {
    const delayUntilEpochMS = resolveDelayEpochMS(options);
    const shardKey = typeof options === 'object' ? options.shardKey : undefined;
    return await bindShardKeys([[workflowID, shardKey]], () =>
      this.systemDatabase.setWorkflowDelay(workflowID, delayUntilEpochMS),
    );
  }

  deleteWorkflow(workflowID: string, deleteChildren: boolean = false, options?: ShardKeyOptions): Promise<void> {
    return this.deleteWorkflows([workflowID], deleteChildren, options);
  }

  async deleteWorkflows(
    workflowIDs: string[],
    deleteChildren: boolean = false,
    options?: ShardKeyOptions,
  ): Promise<void> {
    return await bindShardKeys(
      workflowIDs.map((wid) => [wid, options?.shardKey] as const),
      () => this.systemDatabase.deleteWorkflows(workflowIDs, deleteChildren),
    );
  }

  async forkWorkflow(
    workflowID: string,
    startStep: number,
    options?: {
      newWorkflowID?: string;
      applicationVersion?: string;
      timeoutMS?: number;
      queueName?: string;
      queuePartitionKey?: string;
      replacementChildren?: Record<string, string>;
      shardKey?: string;
    },
  ): Promise<string> {
    return await bindShardKeys([[workflowID, options?.shardKey]], () =>
      forkWorkflow(this.systemDatabase, workflowID, startStep, options),
    );
  }

  /**
   * Copy one archived snapshot of a workflow back into the system database.
   * @param workflowID - The workflow's ID. It must not already be in the system database.
   * @param completedAt - The snapshot to import, as its `WorkflowStatus.completedAt` (Unix epoch ms). The imported workflow's completedAt is the import time, so retention keeps it for its usual period from now.
   * @returns A handle to the imported workflow
   * @throws DBOSWorkflowArchiveNotConfiguredError if this client has no `workflowArchive`
   * @throws DBOSNonExistentWorkflowError if the archive has no such snapshot
   * @throws DBOSWorkflowIDInUseError if the workflow ID is already in the system database
   */
  async importArchivedWorkflow<T = unknown>(
    workflowID: string,
    completedAt: number,
  ): Promise<WorkflowHandle<Awaited<T>>> {
    await importArchivedWorkflow(this.systemDatabase, this.#workflowArchive, workflowID, completedAt);
    return this.retrieveWorkflow<T>(workflowID);
  }

  /**
   * Rewind a workflow: drop its recorded history from `startStep` onwards and
   * re-enqueue it under the same ID, so a replay re-executes everything from there.
   * Only a workflow in a terminal state can be rewound; cancel a running one first.
   *
   * Note this drops the system database's history only: datasource checkpoints
   * are only rewindable from within the application with `DBOS.rewindWorkflow`,
   * which rewinds every data source registered in the process along with it.
   *
   * @returns a WorkflowHandle for the rewound workflow, under its original ID.
   */
  async rewindWorkflow<T = unknown>(
    workflowID: string,
    options?: {
      startStep?: number;
      applicationVersion?: string;
      queueName?: string;
      queuePartitionKey?: string;
      shardKey?: string;
    },
  ): Promise<WorkflowHandle<Awaited<T>>> {
    await bindShardKeys([[workflowID, options?.shardKey]], () =>
      rewindWorkflow(this.systemDatabase, [], workflowID, options?.startStep ?? 0, options ?? {}),
    );
    return this.retrieveWorkflow<T>(workflowID, { shardKey: options?.shardKey });
  }

  async getWorkflow(workflowID: string, options?: ShardKeyOptions): Promise<WorkflowStatus | undefined> {
    return await bindShardKeys([[workflowID, options?.shardKey]], () => getWorkflow(this.systemDatabase, workflowID));
  }

  listWorkflows(input: GetWorkflowsInput): Promise<WorkflowStatus[]> {
    return listWorkflows(this.systemDatabase, input);
  }

  listQueuedWorkflows(input: GetWorkflowsInput): Promise<WorkflowStatus[]> {
    return listQueuedWorkflows(this.systemDatabase, input);
  }

  async listWorkflowSteps(
    workflowID: string,
    options?: ListWorkflowStepsOptions & ShardKeyOptions,
  ): Promise<StepInfo[] | undefined> {
    return await bindShardKeys([[workflowID, options?.shardKey]], () =>
      listWorkflowSteps(this.systemDatabase, workflowID, true, options),
    );
  }

  /**
   * Waits for any one of the given workflows to finish and returns its handle.
   * @param handles - Non-empty array of workflow handles to wait on
   * @param options - {@link ClientWaitFirstOptions}: the polling interval, a timeout or deadline (by default, waits
   *   until one finishes), and a `signal` that stops the wait when aborted
   * @returns The first handle whose workflow has finished. Rejects with a `TimeoutError` at the timeout, and with the
   *   signal's reason if aborted.
   */
  async waitFirst(
    handles: WorkflowHandle<unknown>[],
    options?: ClientWaitFirstOptions,
  ): Promise<WorkflowHandle<unknown>> {
    if (options?.suspend) throw new DBOSError('A DBOSClient cannot suspend');
    const pollingIntervalMs = resolvePollingIntervalMs(options);
    if (handles.length === 0) {
      throw new Error('handles must not be empty');
    }
    const handleMap = new Map<string, WorkflowHandle<unknown>>();
    for (const handle of handles) {
      if (handleMap.has(handle.workflowID)) {
        throw new Error(`Duplicate workflow ID in waitFirst: ${handle.workflowID}`);
      }
      handleMap.set(handle.workflowID, handle);
    }
    const waitOptions = { signal: options?.signal, timeoutMS: waitTimeoutMS(options ?? {}) };
    const completedId = await abortableWait(waitOptions, (signal) =>
      bindShardKeys(
        handles.map((h) => [h.workflowID, h.shardKey] as const),
        () => this.systemDatabase.awaitFirstWorkflowId([...handleMap.keys()], undefined, pollingIntervalMs, signal),
      ),
    );
    return handleMap.get(completedId)!;
  }

  /**
   * Waits for all of the given workflows to finish.
   * @param handles - Array of workflow handles to wait on
   * @param options - {@link ClientWaitAllOptions}: the polling interval, a timeout or deadline (by default, waits
   *   until all finish), and a `signal` that stops the wait when aborted
   * @returns The input handles, in the same order. Rejects with a `TimeoutError` at the timeout, and with the
   *   signal's reason if aborted.
   */
  async waitAll<R>(handles: WorkflowHandle<R>[], options?: ClientWaitAllOptions): Promise<WorkflowHandle<R>[]> {
    if (handles.length === 0) {
      return [];
    }
    const pollingIntervalMs = resolvePollingIntervalMs(options);
    const workflowIds = [...new Set(handles.map((handle) => handle.workflowID))];
    const waitOptions = { signal: options?.signal, timeoutMS: waitTimeoutMS(options ?? {}) };
    await abortableWait(waitOptions, (signal) =>
      bindShardKeys(
        handles.map((h) => [h.workflowID, h.shardKey] as const),
        () => this.systemDatabase.awaitWorkflowIds(workflowIds, undefined, pollingIntervalMs, signal),
      ),
    );
    return handles;
  }

  /**
   * Read values from a stream as an async generator.
   * This function reads values from a stream identified by the workflowID and key,
   * yielding each value in order until the stream is closed or the workflow terminates.
   * @param workflowID - The ID of the workflow that wrote to the stream
   * @param key - The stream key to read from
   * @param options - Optional settings, including the offset to start reading from, and a `signal` that stops the
   *   read when aborted (the generator then throws the signal's reason)
   * @returns An async generator that yields each value in the stream until the stream is closed
   */
  async *readStream<T>(
    workflowID: string,
    key: string,
    options: ClientReadStreamOptions = {},
  ): AsyncGenerator<T, void, unknown> {
    // A client never runs inside a workflow, so its reads are not checkpointed.
    yield* readStreamCore<T>(this.systemDatabase, this.serializer, workflowID, key, {
      offset: resolveStreamOffset(options),
      pollingIntervalMs: resolveStreamPollingIntervalMs(options) ?? this.systemDatabase.dbPollingIntervalStreamMs,
      timeoutMS: resolveStreamTimeoutMS(options),
      functionName: DBOS_FUNCNAME_READSTREAM,
      checkpoint: false,
      shardKey: options.shardKey,
      signal: options.signal,
    });
  }

  /**
   * Read the single value at one offset of a stream, waiting for it to be written.
   * @param workflowID - The ID of the workflow that wrote to the stream
   * @param key - The stream key to read from
   * @param offset - The offset to read
   * @param options - Optional settings, including how long to wait for the value, and a `signal` that stops the wait
   *   when aborted (rejecting with the signal's reason)
   * @returns The value at the offset
   * @throws DBOSStreamTimeoutError - If the timeout passes, or the stream ends before reaching the offset.
   *   A replayed error is revived as a plain `Error`, so match it with `isStreamTimeoutError`, not `instanceof`.
   */
  async readStreamOffset<T>(
    workflowID: string,
    key: string,
    offset: number,
    options: ClientReadStreamOffsetOptions = {},
  ): Promise<T> {
    return await readStreamOffsetCore<T>(this.systemDatabase, this.serializer, workflowID, key, {
      offset: resolveStreamOffset({ ...options, offset }),
      pollingIntervalMs: resolveStreamPollingIntervalMs(options) ?? this.systemDatabase.dbPollingIntervalStreamMs,
      timeoutMS: resolveStreamTimeoutMS(options),
      functionName: DBOS_FUNCNAME_READSTREAM,
      checkpoint: false,
      shardKey: options.shardKey,
      signal: options.signal,
    });
  }

  // ---------------------------------------------------------------------------
  // Dynamic Workflow Schedules
  // ---------------------------------------------------------------------------

  async createSchedule(options: {
    scheduleName: string;
    workflowName: string;
    workflowClassName?: string;
    schedule: string;
    context?: unknown;
    options?: ScheduleOptions;
    /**
     * The application that owns this schedule and runs its workflows. Defaults to the
     * client's own. Leaving both unset creates an unclaimed schedule, which every
     * application sharing the system database will run.
     */
    applicationName?: string;
  }): Promise<void> {
    validateCrontab(options.schedule);
    if (options.options?.cronTimezone) {
      validateTimezone(options.options.cronTimezone);
    }
    const schedInternal: WorkflowScheduleInternal = {
      scheduleId: createScheduleId(),
      scheduleName: options.scheduleName,
      workflowName: options.workflowName,
      workflowClassName: options.workflowClassName ?? '',
      schedule: options.schedule,
      status: 'ACTIVE',
      context: await this.serializer.stringify(options.context),
      lastFiredAt: null,
      automaticBackfill: options.options?.automaticBackfill ?? false,
      cronTimezone: options.options?.cronTimezone ?? null,
      queueName: options.options?.queueName ?? null,
      applicationName: options.applicationName ?? this.systemDatabase.appName,
      shardKey: options.options?.shardKey,
    };
    await this.systemDatabase.createSchedule(schedInternal);
  }

  /**
   * Return registered workflow schedules, optionally filtered. `applicationName`
   * lists only schedules owned by these applications. By default, only lists this
   * application's schedules.
   */
  async listSchedules(filters?: {
    status?: string | string[];
    workflowName?: string | string[];
    scheduleNamePrefix?: string | string[];
    applicationName?: string | string[];
  }): Promise<WorkflowSchedule[]> {
    const results = await this.systemDatabase.listSchedules(filters);
    return await Promise.all(results.map((r) => toWorkflowSchedule(r, this.serializer)));
  }

  async getSchedule(name: string): Promise<WorkflowSchedule | null> {
    const result = await this.systemDatabase.getSchedule(name);
    return result ? await toWorkflowSchedule(result, this.serializer) : null;
  }

  async deleteSchedule(name: string): Promise<void> {
    await this.systemDatabase.deleteSchedule(name);
  }

  async pauseSchedule(name: string): Promise<void> {
    await this.systemDatabase.setScheduleStatus(name, 'PAUSED');
  }

  async resumeSchedule(name: string): Promise<void> {
    await this.systemDatabase.setScheduleStatus(name, 'ACTIVE');
  }

  async updateSchedule(
    name: string,
    updates: {
      schedule?: string;
      context?: unknown;
      automaticBackfill?: boolean;
      cronTimezone?: string | null;
      queueName?: string | null;
    },
  ): Promise<void> {
    if (updates.schedule !== undefined) {
      validateCrontab(updates.schedule);
    }
    if (updates.cronTimezone) {
      validateTimezone(updates.cronTimezone);
    }
    // Only the keys the caller provided are updated. An `undefined` value leaves a field unchanged; `null` clears a nullable field. Including `context` (even as `undefined`) sets it, since `undefined` is a valid empty context.
    const internalUpdates: WorkflowScheduleUpdate = {};
    if (updates.schedule !== undefined) internalUpdates.schedule = updates.schedule;
    if ('context' in updates) internalUpdates.context = await this.serializer.stringify(updates.context);
    if (updates.automaticBackfill !== undefined) internalUpdates.automaticBackfill = updates.automaticBackfill;
    if (updates.cronTimezone !== undefined) internalUpdates.cronTimezone = updates.cronTimezone;
    if (updates.queueName !== undefined) internalUpdates.queueName = updates.queueName;
    await this.systemDatabase.updateSchedule(name, internalUpdates);
  }

  async applySchedules(
    schedules: Array<{
      scheduleName: string;
      workflowName: string;
      workflowClassName?: string;
      schedule: string;
      context?: unknown;
      automaticBackfill?: boolean;
      cronTimezone?: string;
      queueName?: string;
      applicationName?: string;
      shardKey?: string;
    }>,
  ): Promise<void> {
    const internals: WorkflowScheduleInternal[] = [];
    for (const sched of schedules) {
      validateCrontab(sched.schedule);
      if (sched.cronTimezone) {
        validateTimezone(sched.cronTimezone);
      }
      internals.push({
        scheduleId: createScheduleId(),
        scheduleName: sched.scheduleName,
        workflowName: sched.workflowName,
        workflowClassName: sched.workflowClassName ?? '',
        schedule: sched.schedule,
        status: 'ACTIVE',
        context: await this.serializer.stringify(sched.context),
        lastFiredAt: null,
        automaticBackfill: sched.automaticBackfill ?? false,
        cronTimezone: sched.cronTimezone ?? null,
        queueName: sched.queueName ?? null,
        applicationName: sched.applicationName ?? this.systemDatabase.appName,
        shardKey: sched.shardKey,
      });
    }
    await this.systemDatabase.applySchedules(internals);
  }

  async triggerSchedule(name: string): Promise<WorkflowHandle<unknown>> {
    const workflowID = await triggerSchedule(this.systemDatabase, this.serializer, name);
    return new ClientHandle(this.systemDatabase, workflowID, await scheduleShardKey(this.systemDatabase, name));
  }

  async backfillSchedule(name: string, start: Date, end: Date): Promise<WorkflowHandle<unknown>[]> {
    const workflowIDs = await backfillSchedule(this.systemDatabase, this.serializer, name, start, end);
    const shardKey = await scheduleShardKey(this.systemDatabase, name);
    return workflowIDs.map((id) => new ClientHandle(this.systemDatabase, id, shardKey));
  }

  // ==================== Application Versions ====================

  async listApplicationVersions(): Promise<VersionInfo[]> {
    return this.systemDatabase.listApplicationVersions();
  }

  async getLatestApplicationVersion(): Promise<VersionInfo> {
    return this.systemDatabase.getLatestApplicationVersion();
  }

  /**
   * Set a version as the latest by updating its timestamp to now. `applicationName`
   * is the application to act as, defaulting to this client's. Version names are
   * global, so promoting one registered by a different application throws.
   */
  async setLatestApplicationVersion(versionName: string, options?: { applicationName?: string }): Promise<void> {
    await this.systemDatabase.updateApplicationVersionTimestamp(versionName, Date.now(), options?.applicationName);
  }

  // ==================== Application Rename ====================

  /**
   * Give an application ownership of rows another name holds, rows nobody holds, or
   * both. Do not run while the application being renamed is running.
   *
   * @param oldName - The application's previous name. `undefined` moves nothing but the
   *   unclaimed rows, so it requires `adoptUnclaimedRows`.
   * @param newName - The application that ends up owning the rows.
   * @param options.batchSize - Terminal workflows and steps are re-owned this many at a
   *   time. `null` moves them in a single transaction.
   * @param options.adoptUnclaimedRows - Also take rows no application owns. Defaults to false.
   * @returns The number of rows moved, by table.
   */
  async renameApplication(
    oldName: string | undefined,
    newName: string,
    options: { batchSize?: number | null; adoptUnclaimedRows?: boolean } = {},
  ): Promise<ApplicationRowCounts> {
    return await this.systemDatabase.renameApplication(oldName, newName, options);
  }
}
