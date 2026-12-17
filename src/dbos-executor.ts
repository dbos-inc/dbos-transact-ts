import {
  DBOSError,
  DBOSInitializationError,
  DBOSWorkflowConflictError,
  DBOSNotRegisteredError,
  DBOSMaxStepRetriesError,
  DBOSMaxRecoveryAttemptsExceededError,
  DBOSWorkflowCancelledError,
  DBOSUnexpectedStepError,
  DBOSAwaitedWorkflowCancelledError,
  DBOSWorkflowSuspendedError,
  DBOSQueueDuplicatedError,
  DBOSWorkflowIDInUseError,
  DBOSStepTimeoutError,
  DBOSInvalidWorkflowInputError,
  DBOSUnserializableStepError,
} from './error';
import {
  InvokedHandle,
  type WorkflowHandle,
  type WorkflowParams,
  RetrievedHandle,
  StatusString,
  type WorkflowStatus,
  type StepInfo,
  type ListWorkflowStepsOptions,
  WorkflowConfig,
  DEFAULT_MAX_RECOVERY_ATTEMPTS,
} from './workflow';

import {
  DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
  durableRetryReservedIDs,
  retryDelaySeconds,
  type StepConfig,
  validateStepConfig,
} from './step';
import * as enterprise from './enterprise';
import type { ConductorConnection } from './enterprise';
import type { ExternalStore } from './external_storage';
import { checkArchiveSupported, type WorkflowArchive } from './workflow_archive';
import { type AutoUpgradeLoop, autoUpgradableWorkflows, type EnrolledWorkflow } from './auto_upgrade';
import { TelemetryCollector } from './telemetry/collector';
import { type DBOSSpan, getActiveSpan, runWithTrace, SpanStatusCode, Tracer } from './telemetry/traces';
import { DBOSContextualLogger, DLogger, GlobalLogger } from './telemetry/logs';
import { TelemetryExporter } from './telemetry/exporters';
import {
  createSystemDatabase,
  type SystemDatabase,
  type RecoveredWorkflow,
  type WorkflowStatusInternal,
  type SystemDatabaseStoredResult,
  type CancellationWatch,
  DBOS_FUNCNAME_SLEEP,
} from './system_database';
import { randomUUID } from 'node:crypto';
import { bindShardKeys, withClearedShardKeyState } from './shard_keys';
import {
  ConfiguredInstance,
  findClassOperation,
  getConfiguredInstance,
  getLifecycleListeners,
  UntypedAsyncFunction,
  TypedAsyncFunction,
  getFunctionRegistrationByName,
  getAllRegisteredFunctions,
  getFunctionRegistration,
  getAllRegisteredClassNames,
  getClassRegistrationByName,
  getRegisteredFunctionFullName,
  transactionalDataSources,
} from './decorators';
import { JsonWorkflowArgs } from '../schemas/system_db_schema';
import { DurableObject, getDurableObjectClass, objectSerialization } from './durable_object';
import {
  runInStepContext,
  functionIDGetIncrement,
  runWithParentContext,
  getCurrentContextStore,
  DBOSLocalCtx,
  runWithTopContext,
  runWithoutAbortableDbRetries,
} from './context';
import { globalParams, sleepms, sleepConfig, INTERNAL_QUEUE_NAME, Semaphore } from './utils';
import {
  DBOSPortableJSON,
  DBOSSerializer,
  deserializePositionalArgs,
  deserializeResError,
  reviveResError,
  deserializeValue,
  serializeFunctionInputOutput,
  serializeFunctionInputOutputWithSerializer,
  serializeResError,
  serializeResErrorWithSerializer,
} from './serialization';
import { GetWorkflowsInput } from '.';

import { wfQueueRunner } from './wfqueue';
import { DynamicSchedulerLoop } from './scheduler/scheduler';
import * as crypto from 'crypto';
import {
  deleteCompletedDataSourceCheckpoints,
  dropRewoundDataSourceCheckpoints,
  forkWorkflow,
  listQueuedWorkflows,
  listWorkflows,
  listWorkflowSteps,
  rewindWorkflow,
  rewindWorkflows,
  toWorkflowStatus,
  backgroundJobsLoop,
  BackgroundLease,
} from './workflow_management';
import { maskDatabaseUrl } from './database_utils';
import type { DataSourceTransactionHandler } from './datasource';
import { Pool, type PoolClient } from 'pg';

// eslint-disable-next-line @typescript-eslint/no-empty-object-type
interface DBOSNull {}
const dbosNull: DBOSNull = {};

export const DBOS_QUEUE_MIN_PRIORITY = 0;
export const DBOS_QUEUE_MAX_PRIORITY = 2 ** 31 - 1; // 2,147,483,647

/* Interface for DBOS configuration */
export interface DBOSConfig {
  /** Application name; scopes this app's workflows, queues, and schedules in the system database. */
  name: string;

  systemDatabaseUrl?: string;
  systemDatabasePoolSize?: number;
  /**
   * An optional pre-configured connection pool to use for the system database. DBOS uses this
   * pool instead of its own; its configuration is your responsibility. We recommend attaching
   * error handlers to it so connection failures are handled.
   */
  systemDatabasePool?: Pool;
  systemDatabaseSchemaName?: string;
  /**
   * Maximum number of DB-backed polling reads (from wait operations such as
   * `getResult`, `recv`, and `getEvent`) that may run concurrently against the
   * system database pool. This keeps high-fan-out polling from checking out
   * every pool client and starving control-plane operations such as
   * enqueue/dequeue, status writes, recovery, and cancellation.
   *
   * Defaults to half the system database pool size (minimum 1). Set to a
   * non-positive value to disable the limiter.
   */
  systemDatabasePollingConcurrency?: number;

  enableOTLP?: boolean;
  tracingEnabled?: boolean;
  logLevel?: string;
  /**
   * A custom logger to which DBOS directs all its internal logging, replacing
   * the built-in console and OTLP log sinks. See {@link DLogger} for the
   * contract implementations must follow. When set:
   * - `logLevel` does not filter calls to it; level routing is its job.
   * - Logs are not exported over OTLP even if `enableOTLP` is on (traces are
   *   unaffected).
   * - DBOS never flushes or closes it; the caller owns its lifecycle.
   */
  logger?: DLogger;
  addContextMetadata?: boolean;
  otlpTracesEndpoints?: string[];
  otlpLogsEndpoints?: string[];
  /**
   * How DBOS span attribute names are emitted to OTLP. Defaults to `'legacy'`
   * for backward compatibility. Set to `'semconv'` to emit OTel-style names
   * under the `dbos.*` namespace. See {@link OtelAttributeFormat}.
   */
  otelAttributeFormat?: OtelAttributeFormat;

  /** @deprecated Ignored: the admin server has been removed. */
  adminPort?: number;
  /** @deprecated Ignored: the admin server has been removed. */
  runAdminServer?: boolean;

  applicationVersion?: string;
  executorID?: string;

  serializer?: DBOSSerializer;
  /**
   * @deprecated Pins the application version to "PATCHING_ENABLED" so every deployment shares one version.
   * DBOS.patch and DBOS.deprecatePatch no longer require it; set `applicationVersion` explicitly instead.
   */
  enablePatching?: boolean;
  /** The key that entitles this application to Transact Enterprise features. */
  transactEnterpriseKey?: string;
  /**
   * If true, workflows registered by this application are auto-upgraded to the latest application
   * version: work left ENQUEUED, DELAYED, or PENDING on an older version is moved to the latest one.
   * Individual workflows can opt in or out at registration.
   * Requires Transact Enterprise. Defaults to false.
   */
  autoUpgrade?: boolean;
  /** Milliseconds between two auto-upgrade passes. Defaults to 30000. */
  autoUpgradeIntervalMs?: number;
  /** Use Transact Enterprise's sharded system database, where every workflow names a shard key. Defaults to false. */
  sharding?: boolean;
  /**
   * Turn on suspend mode (Transact Enterprise): `DBOS.recv` and `DBOS.sleep` called with `suspend: true`
   * park a waiting workflow in the database instead of holding it in memory, and every send from this
   * process wakes suspended receivers. Defaults to false.
   */
  suspendMode?: boolean;
  /**
   * The object stores for values passed to `DBOS.storeExternalObject`. If there are multiple,
   * `storeExternalObject` must specify one with `storeID`, and each needs a unique `storeID`.
   * Requires Transact Enterprise.
   */
  externalStores?: ExternalStore[];
  /**
   * Where workflows are archived once they reach a terminal status. Retention then only deletes
   * workflows already archived. Not supported on a sharded system database or CockroachDB.
   * Requires Transact Enterprise.
   */
  workflowArchive?: WorkflowArchive;
  /**
   * Milliseconds the latest application version must have been the latest before auto-upgrade
   * re-enqueues PENDING workflows left on older versions.
   */
  autoUpgradeGraceMs?: number;
  /**
   * Restrict this process to only dequeue from the named queues. A name that
   * matches nothing at launch is deferred — a queue registered later under that
   * name will be picked up by the supervisor.
   */
  listenQueues?: string[];
  /**
   * Maximum number of independent queue dispatch cycles that may run concurrently
   * in this executor. Defaults to 3. Set to 1 to serialize queue dispatch.
   * This does not limit workflow concurrency or system-database polling reads.
   *
   * Each concurrent dispatch checks out a system-database connection for the
   * duration of its dequeue transaction, so values approaching
   * `systemDatabasePoolSize` (default 10, of which the polling limiter already
   * reserves half) leave little of the pool for control-plane operations.
   */
  maxConcurrentQueueDispatches?: number;
  schedulerPollingIntervalMs?: number;
  useListenNotify?: boolean;
  /** Interval (ms) for coalescing LISTEN/NOTIFY notifications (streams and events) off the write path; bounds read latency. Default 10, min 1. */
  notificationCoalesceMs?: number;
  /**
   * Statement timeout, in milliseconds, for read-only observability queries against the system
   * database. Defaults to 30000. Set to 0 or less to disable the cap.
   */
  observabilityQueryTimeoutMs?: number;
  /**
   * PostgreSQL `idle_in_transaction_session_timeout`, in milliseconds, for connections of the system
   * database pool DBOS creates: the server ends a session left idle inside an open transaction this
   * long, releasing its locks. Defaults to 60000. Set to 0 or less to leave the server's setting in
   * place. Not applied to a custom `systemDatabasePool` or when the connection string's `options`
   * already sets it.
   */
  systemDatabaseIdleTransactionTimeoutMs?: number;
  /**
   * Whether the statements every workflow and step runs against the system database are named prepared
   * statements, which the server parses and plans once per connection rather than on every call. Defaults to true.
   * Set to false behind a connection pooler that does not keep prepared statements, such as PgBouncer in
   * transaction mode before 1.21 or with `max_prepared_statements = 0`. Without that, DBOS turns them off
   * itself, with a warning, the first time a connection loses one.
   */
  systemDatabasePreparedStatements?: boolean;
  /**
   * Whether to create and migrate the system database on launch. Defaults to true.
   *
   * Set to false for a process that must not alter the schema, such as one whose database
   * role cannot run DDL, or a deployment that migrates out of band with `npx dbos schema`.
   * Launch then verifies the schema instead: a system database that is missing, or behind
   * the version this build requires, fails with a `DBOSInitializationError`.
   */
  runMigrations?: boolean;
}

export interface DBOSRuntimeConfig {
  start: string[];
}

export interface TelemetryConfig {
  logs: LoggerConfig;
  OTLPExporter: OTLPExporterConfig;
  otelAttributeFormat: OtelAttributeFormat;
}

/**
 * How DBOS span attribute names are emitted to OTLP.
 *
 * - `'legacy'` (default) — original DBOS names (e.g. `operationUUID`, `applicationID`).
 *   Preserves backward compatibility with existing dashboards and the Python
 *   `dbos-transact` SDK.
 * - `'semconv'` — OpenTelemetry-style names under the `dbos.*` namespace (e.g.
 *   `dbos.operation.workflow_id`, `dbos.application.id`). Follows
 *   https://opentelemetry.io/docs/specs/semconv/general/attribute-naming/.
 */
export type OtelAttributeFormat = 'legacy' | 'semconv';

export interface OTLPExporterConfig {
  logsEndpoint?: string[];
  tracesEndpoint?: string[];
}

export interface LoggerConfig {
  logLevel?: string;
  addContextMetadata?: boolean;
  logger?: DLogger;
}

export type DBOSConfigInternal = {
  name?: string;

  systemDatabaseUrl: string;
  sysDbPoolSize?: number;
  systemDatabasePollingConcurrency?: number;
  systemDatabasePool?: Pool;
  systemDatabaseSchemaName: string;
  serializer: DBOSSerializer;

  telemetry: TelemetryConfig;

  schedulerPollingIntervalMs?: number;
  maxConcurrentQueueDispatches?: number;
  useListenNotify: boolean;
  notificationCoalesceMs?: number;
  observabilityQueryTimeoutMs?: number;
  systemDatabaseIdleTransactionTimeoutMs?: number;
  systemDatabasePreparedStatements: boolean;
  runMigrations: boolean;
  autoUpgrade: boolean;
  autoUpgradeIntervalMs?: number;
  autoUpgradeGraceMs?: number;
  sharding: boolean;
  suspendMode: boolean;
  externalStores: ExternalStore[];
  workflowArchive?: WorkflowArchive;
};

export interface InternalWorkflowParams extends WorkflowParams {
  /** Set only by queue dispatch: the claimed row this run was started from. */
  readonly dequeuedStatus?: WorkflowStatusInternal;
  /** Set with dequeuedStatus: the token the claim wrote, never re-read from the row, where a later claim's token is not ours. */
  readonly ownerXid?: string;
}

/** Options for assembling an ENQUEUED workflow row without persisting it. */
export interface PrepareEnqueuedWorkflowOptions {
  /** Queue the workflow is enqueued on. */
  readonly queueName: string;
  /** Workflow ID. Doubles as the idempotency key for a batch insert, so it must be deterministic. */
  readonly workflowID: string;
  /**
   * Partition key for a partitioned queue. Not validated here: a partitioned queue only ever
   * dequeues rows that carry a key, so a row enqueued onto one without a key sits ENQUEUED
   * forever rather than failing.
   */
  readonly queuePartitionKey?: string;
  /** The object an instance-method workflow runs on: a `ConfiguredInstance` or a durable object ref. */
  readonly target?: ConfiguredInstance | DurableObject;
}

export const OperationType = {
  WORKFLOW: 'workflow',
  TRANSACTION: 'transaction',
  STEP: 'step',
} as const;

export class DBOSExecutor {
  initialized: boolean;
  conductor: ConductorConnection | undefined = undefined;
  autoUpgrader: AutoUpgradeLoop | undefined = undefined;
  // System Database
  readonly systemDatabase: SystemDatabase;
  // Set when external stores are configured
  readonly externalStorage: enterprise.ExternalStorage | undefined;
  // Set when a workflow archive is configured; the archiver is built at init and started at launch.
  readonly workflowArchive: WorkflowArchive | undefined;
  archiver: enterprise.Archiver | undefined = undefined;

  static readonly defaultNotificationTimeoutSec = 60;

  readonly logger: GlobalLogger;
  readonly ctxLogger: DBOSContextualLogger;
  readonly tracer: Tracer;
  readonly serializer: DBOSSerializer;

  #wfqEnded?: Promise<void> = undefined;
  #backgroundJobsAbort?: AbortController = undefined;
  #backgroundJobsEnded?: Promise<void> = undefined;
  #eventReceiversActive = false;
  // Init and deactivate run one at a time, so overlapping calls can't interleave their awaits.
  readonly receiversLock = new Semaphore(1);
  // Held while this process holds the background-jobs lock; the scheduler fires only then.
  readonly backgroundLease = new BackgroundLease();
  // Owned by this executor, not the global lifecycle registry, so a relaunch doesn't also restart a previous executor's scheduler.
  readonly #scheduler: DynamicSchedulerLoop;

  readonly executorID: string = globalParams.executorID;

  static globalInstance: DBOSExecutor | undefined = undefined;

  /* WORKFLOW EXECUTOR LIFE CYCLE MANAGEMENT */
  constructor(readonly config: DBOSConfigInternal) {
    const telemetryCollector = new TelemetryCollector(new TelemetryExporter(config.telemetry.OTLPExporter));
    this.logger = new GlobalLogger(telemetryCollector, this.config.telemetry.logs, this.appName);
    this.ctxLogger = new DBOSContextualLogger(this.logger, () => getActiveSpan());
    this.tracer = new Tracer(telemetryCollector, config.telemetry.otelAttributeFormat);
    this.serializer = config.serializer;

    this.logger.debug(`Using ${this.config.sharding ? 'sharded ' : ''}Postgres system database`);
    this.systemDatabase = createSystemDatabase({
      systemDatabaseUrl: this.config.systemDatabaseUrl,
      logger: this.logger,
      serializer: this.serializer,
      sysDbPoolSize: this.config.sysDbPoolSize,
      systemDatabasePool: this.config.systemDatabasePool,
      schemaName: this.config.systemDatabaseSchemaName,
      useListenNotify: this.config.useListenNotify,
      pollingConcurrency: this.config.systemDatabasePollingConcurrency,
      notificationCoalesceMs: this.config.notificationCoalesceMs,
      appName: this.appName,
      observabilityQueryTimeoutMs: this.config.observabilityQueryTimeoutMs,
      idleTransactionTimeoutMs: this.config.systemDatabaseIdleTransactionTimeoutMs,
      preparedStatements: this.config.systemDatabasePreparedStatements,
      sharding: this.config.sharding,
      suspendMode: this.config.suspendMode,
    });

    // Built before recovery and queues start, as their workflows may use external objects.
    if (config.externalStores.length > 0) {
      const { ExternalStorage } = enterprise.load(enterprise.EXTERNAL_STORAGE.description);
      this.externalStorage = new ExternalStorage(this.systemDatabase, {
        stores: config.externalStores,
        serializer: this.serializer,
        checkCallerOwner: true,
        isActiveWorkflow: (workflowID) => this.systemDatabase.checkForRunningWorkflow(workflowID),
      });
      const storage = this.externalStorage;
      this.systemDatabase.onIdle = (workflowID) => storage.releaseWorkflow(workflowID);
    }

    this.workflowArchive = config.workflowArchive;
    if (this.workflowArchive !== undefined) {
      // Before any workflow runs, so every terminal transition is queued for archiving.
      this.systemDatabase.archiveCompletions = true;
    }

    this.#scheduler = new DynamicSchedulerLoop(
      this.systemDatabase,
      this.serializer,
      this.logger,
      config.schedulerPollingIntervalMs,
      () => this.backgroundLease.held(),
    );

    this.initialized = false;
    DBOSExecutor.globalInstance = this;
  }

  get appName(): string | undefined {
    return this.config.name;
  }

  autoUpgradableWorkflows(): EnrolledWorkflow[] {
    return autoUpgradableWorkflows(this.config.autoUpgrade);
  }

  async init(): Promise<void> {
    if (this.initialized) {
      this.logger.error('Workflow executor already initialized!');
      return;
    }
    try {
      await this.systemDatabase.init(this.config.runMigrations);
    } catch (err) {
      if (err instanceof DBOSInitializationError) {
        throw err;
      }
      this.logger.error(err);
      let message = 'Failed to initialize workflow executor: ';
      if (err instanceof AggregateError) {
        for (const error of err.errors as Error[]) {
          message += `${error.message}; `;
        }
      } else if (err instanceof Error) {
        message += err.message;
      } else {
        message += String(err);
      }
      throw new DBOSInitializationError(message, err instanceof Error ? err : undefined);
    }
    if (this.workflowArchive !== undefined) {
      // Before recovery, so a refused archive runs no workflow.
      await checkArchiveSupported(this.systemDatabase);
      const { Archiver } = enterprise.load(enterprise.WORKFLOW_ARCHIVE.description);
      this.archiver = new Archiver(this, this.workflowArchive);
    }
    this.initialized = true;

    // Compute the application version if not provided
    if (globalParams.appVersion === '') {
      globalParams.appVersion = this.computeAppVersion();
    }

    // Any initialization hooks
    const classnames = getAllRegisteredClassNames();
    for (const cls of classnames) {
      // Init its configurations
      const creg = getClassRegistrationByName(cls);
      for (const [_cfgname, cfg] of creg.configuredInstances) {
        await cfg.initialize();
      }
    }

    this.logger.info(`Initializing DBOS (v${globalParams.dbosVersion})`);
    this.logger.info(`System Database URL: ${maskDatabaseUrl(this.config.systemDatabaseUrl)}`);
    this.logger.info(`Executor ID: ${this.executorID}`);
    this.logger.info(`Application version: ${globalParams.appVersion}`);

    if (!this.conductor) {
      await this.recoverPendingWorkflows([this.executorID], globalParams.appVersion);
    }

    this.logger.info('DBOS launched!');
  }

  /** Wait up to `timeoutMS` for workflows running in this process to finish. Without a timeout, do not wait. */
  async awaitRunningWorkflows(timeoutMS?: number) {
    await this.systemDatabase.awaitRunningWorkflows(timeoutMS);
  }

  /** Stop the background jobs and the scheduler. Called after the shutdown drain, so timeouts and schedules still fire while workflows finish. */
  async stopBackgroundJobs() {
    this.#backgroundJobsAbort?.abort();
    await Promise.all([this.#scheduler.destroy(), this.#backgroundJobsEnded]);
    this.#backgroundJobsAbort = undefined;
    this.#backgroundJobsEnded = undefined;
  }

  async destroy() {
    try {
      await this.stopBackgroundJobs();
      await this.systemDatabase.destroy();
      await this.logger.destroy();
    } catch (err) {
      const e = err as Error;
      this.logger.error(e);
      throw err;
    }
  }

  #getFunctionInfoFromWFStatus(wf: WorkflowStatusInternal) {
    if (wf.objectName !== undefined) {
      // A durable object method is found on the object's class, or on the base it inherits it from.
      const objectClass = getDurableObjectClass(wf.objectName);
      const methReg = objectClass ? findClassOperation(objectClass, wf.workflowName) : undefined;
      return { methReg, configuredInst: null, objectClass };
    }
    const methReg = getFunctionRegistrationByName(wf.workflowClassName, wf.workflowName);
    return {
      methReg,
      configuredInst: getConfiguredInstance(wf.workflowClassName, wf.workflowConfigName),
      objectClass: undefined,
    };
  }

  static async reviveResultOrError<R = unknown>(r: SystemDatabaseStoredResult, serializer: DBOSSerializer): Promise<R> {
    if (r.error) {
      throw await deserializeResError(r.error, r.serialization ?? null, serializer);
    }
    return (await deserializeValue(r.output ?? null, r.serialization ?? null, serializer)) as R;
  }

  async workflow<T extends unknown[], R>(
    wf: TypedAsyncFunction<T, R>,
    params: InternalWorkflowParams,
    ...args: T
  ): Promise<WorkflowHandle<R>> {
    return this.internalWorkflow(wf, params, undefined, undefined, ...args);
  }

  /**
   * Build, without persisting, an ENQUEUED status row for `wf` on `options.queueName`.
   *
   * For batch enqueuers (e.g. a Kafka consumer) that persist many rows in one transaction via
   * {@link SystemDatabase.enqueueWorkflows}. Any ambient DBOS context is ignored: the workflow ID and
   * enqueue options are passed explicitly, and the row inherits no parent, auth, or attributes.
   */
  async prepareEnqueuedWorkflow<T extends unknown[], R>(
    wf: TypedAsyncFunction<T, R>,
    args: T,
    options: PrepareEnqueuedWorkflowOptions,
  ): Promise<WorkflowStatusInternal> {
    const wInfo = getFunctionRegistration(wf);
    if (!wInfo || !wInfo.workflowConfig) {
      throw new DBOSNotRegisteredError(wf.name, `${wf.name} is not a registered workflow function`);
    }
    const target = options.target;
    if (wInfo.isInstance && target === undefined) {
      // Without a target the row names no instance, so the dequeuer would run the workflow with a null `this`.
      throw new DBOSError(
        `Cannot enqueue instance method "${wInfo.name}" in a batch without a target. Pass its ConfiguredInstance or durable object ref as \`target\`.`,
      );
    }
    if (target !== undefined && !wInfo.isInstance) {
      throw new DBOSError(`Cannot enqueue "${wInfo.name}" with a target: it is not an instance method`);
    }
    const isObjectMethod = wInfo.isDurableObjectMethod === true;
    if (target !== undefined && isObjectMethod !== target instanceof DurableObject) {
      throw new DBOSError(
        isObjectMethod
          ? `Durable object workflow "${wInfo.name}" must be enqueued with a durable object ref as its target`
          : `Workflow "${wInfo.name}" is not a durable object method; its target must be a ConfiguredInstance`,
      );
    }
    const objectTarget = target instanceof DurableObject ? target : undefined;
    const configTarget = target instanceof ConfiguredInstance ? target : undefined;
    const { name: workflowName, className } = getRegisteredFunctionFullName(wf);
    const workflowClassName = objectTarget ? '' : className;
    const serializationType =
      wInfo.workflowConfig.serialization ?? (objectTarget ? objectSerialization(objectTarget.constructor) : undefined);
    let funcArgs: Awaited<ReturnType<typeof serializeFunctionInputOutput>>;
    try {
      funcArgs = await serializeFunctionInputOutput(
        serializationType === 'portable' ? ({ positionalArgs: args } as JsonWorkflowArgs) : args,
        [workflowName, '<arguments>'],
        this.serializer,
        serializationType,
      );
    } catch (e) {
      // Tagged so a batch enqueuer can tell "these arguments are bad" apart from the failures above,
      // which condemn every workflow it would enqueue rather than just this one.
      throw new DBOSInvalidWorkflowInputError(workflowName, e);
    }
    return {
      workflowUUID: options.workflowID,
      status: StatusString.ENQUEUED,
      workflowName,
      workflowClassName,
      workflowConfigName: configTarget?.name ?? '',
      queueName: options.queueName,
      output: null,
      error: null,
      authenticatedUser: '',
      assumedRole: '',
      authenticatedRoles: [],
      executorId: globalParams.executorID,
      applicationVersion: globalParams.appVersion,
      applicationID: globalParams.appID,
      input: funcArgs.stringified,
      priority: 0,
      queuePartitionKey: options.queuePartitionKey,
      serialization: funcArgs.sername,
      // This application owns what it starts; reaching another one requires naming it.
      applicationName: globalParams.appName,
      objectName: objectTarget?.objectName,
      objectID: objectTarget?.objectID,
    };
  }

  // If callerWFID and functionID are set, it means the workflow is invoked from within a workflow.
  async internalWorkflow<T extends unknown[], R>(
    wf: TypedAsyncFunction<T, R>,
    params: InternalWorkflowParams,
    callerID?: string,
    callerFunctionID?: number,
    ...args: T
  ): Promise<WorkflowHandle<R>> {
    const workflowID: string = params.workflowUUID ? params.workflowUUID : randomUUID();
    const timeoutMS = params.timeoutMS ?? undefined;
    // If a timeout is explicitly specified, use it over any propagated deadline
    const deadlineEpochMS = params.timeoutMS
      ? // Queued workflows are assigned a deadline on dequeue. Otherwise, compute the deadline immediately
        params.queueName
        ? undefined
        : Date.now() + params.timeoutMS
      : // if no timeout is specified, use the propagated deadline (if any)
        params.deadlineEpochMS;

    const priority = params?.enqueueOptions?.priority;

    const pctx = { ...getCurrentContextStore() }; // function ID was already incremented...

    // Resolve authentication once: explicit params, then the ambient context.
    // The status row, the span, and the workflow's own context must all agree on this.
    const authenticatedUser = params.authenticatedUser ?? pctx?.authenticatedUser ?? '';
    const authenticatedRoles = params.authenticatedRoles ?? pctx?.authenticatedRoles ?? [];

    const wInfo = getFunctionRegistration(wf);
    const wfNames = getRegisteredFunctionFullName(wf);
    const wfname = wfNames.name;
    const wfclassname = wfNames.className;
    const objectTarget = params.target instanceof DurableObject ? params.target : undefined;

    if (!wInfo || !wInfo.workflowConfig) {
      throw new DBOSNotRegisteredError(wf.name);
    }
    const wConfig: WorkflowConfig = wInfo.workflowConfig;

    const maxRecoveryAttempts = wConfig.maxRecoveryAttempts
      ? wConfig.maxRecoveryAttempts
      : DEFAULT_MAX_RECOVERY_ATTEMPTS;

    let serializationType =
      wInfo?.workflowConfig?.serialization ??
      (objectTarget ? objectSerialization(objectTarget.constructor) : undefined);
    let input: string | null;
    let inputSerialization: string | null;
    if (params.dequeuedStatus) {
      // Decoded from the row, as a replay sees them: re-encoding them in the flag's format would change them.
      input = params.dequeuedStatus.input;
      inputSerialization = params.dequeuedStatus.serialization;
    } else {
      const funcArgs = await serializeFunctionInputOutput(
        serializationType === 'portable' ? ({ positionalArgs: args } as JsonWorkflowArgs) : args,
        [wfname, '<arguments>'],
        this.serializer,
        serializationType,
      );
      args =
        serializationType === 'portable'
          ? ((funcArgs.deserialized as JsonWorkflowArgs).positionalArgs! as T)
          : (funcArgs.deserialized as T);
      input = funcArgs.stringified;
      inputSerialization = funcArgs.sername;
    }

    const delaySeconds = params.enqueueOptions?.delaySeconds;
    let delayUntilEpochMS =
      params.queueName !== undefined && delaySeconds !== undefined && delaySeconds > 0
        ? Math.round(Date.now() + delaySeconds * 1000)
        : undefined;
    const debounceDeadlineEpochMS = params.enqueueOptions?.debounceDeadlineEpochMS;
    if (
      delayUntilEpochMS !== undefined &&
      debounceDeadlineEpochMS !== undefined &&
      debounceDeadlineEpochMS < delayUntilEpochMS
    ) {
      delayUntilEpochMS = debounceDeadlineEpochMS;
    }
    // This application owns what it starts; only a debounce acting for another names one here.
    const ownerAppName = params.enqueueOptions?.applicationName ?? globalParams.appName;
    const internalStatus: WorkflowStatusInternal = {
      workflowUUID: workflowID,
      status:
        params.queueName !== undefined
          ? delayUntilEpochMS !== undefined
            ? StatusString.DELAYED
            : StatusString.ENQUEUED
          : StatusString.PENDING,
      workflowName: wfname,
      // A durable object method's row names its object instead of a class or instance.
      workflowClassName: objectTarget ? '' : wfclassname,
      workflowConfigName: objectTarget ? '' : (params.target as ConfiguredInstance | undefined)?.name || '',
      queueName: params.queueName,
      output: null,
      error: null,
      authenticatedUser,
      assumedRole: pctx?.assumedRole || '',
      authenticatedRoles,
      executorId: globalParams.executorID,
      applicationVersion:
        params.enqueueOptions?.applicationVersion ??
        // Left unset for another application, whose own latest version must run it.
        (ownerAppName === globalParams.appName ? globalParams.appVersion : undefined),
      applicationID: globalParams.appID,
      timeoutMS: timeoutMS,
      deadlineEpochMS: deadlineEpochMS,
      input,
      deduplicationID: params.enqueueOptions?.deduplicationID,
      priority: priority ?? 0,
      queuePartitionKey: params.enqueueOptions?.queuePartitionKey,
      parentWorkflowID: callerID,
      serialization: inputSerialization,
      delayUntilEpochMS,
      attributes: params.workflowAttributes,
      debounceDeadlineEpochMS,
      isDebounced: params.enqueueOptions?.isDebounced ?? false,
      applicationName: ownerAppName,
      shardKey: params.shardKey,
      objectName: objectTarget?.objectName,
      objectID: objectTarget?.objectID,
    };
    const shardKey = params.shardKey;

    // Record the workflow's status and inputs before it runs, unless a replayed child start already recorded its outcome.
    if (callerFunctionID !== undefined && callerID !== undefined) {
      const result = await this.systemDatabase.getOperationResultAndThrowIfCancelled(callerID, callerFunctionID);
      if (result) {
        if (result.functionName !== wfname) {
          throw new DBOSUnexpectedStepError(callerID, callerFunctionID, wfname, result.functionName ?? '?');
        }
        if (result.error) {
          throw await deserializeResError(result.error, result.serialization ?? null, this.serializer);
        }
        return new RetrievedHandle(result.childWorkflowID!, result.childShardKey ?? shardKey);
      }
    }
    let ires: Awaited<ReturnType<SystemDatabase['initWorkflowStatus']>>;
    // A direct start's creator token also owns the execution; a dispatch brings its claim's.
    let ownerXid: string;
    const claimed = params.dequeuedStatus;
    if (claimed) {
      if (params.ownerXid === undefined) {
        throw new DBOSError(`Dispatch of workflow ${workflowID} is missing its ownership token`);
      }
      ownerXid = params.ownerXid;
      // The claim counted this dispatch; dead-letter the workflow if that exhausted its attempts.
      const claimedAttempts = claimed.recoveryAttempts ?? 0;
      if (
        claimed.status !== StatusString.SUCCESS &&
        claimed.status !== StatusString.ERROR &&
        claimedAttempts > maxRecoveryAttempts + 1
      ) {
        await bindShardKeys([[workflowID, shardKey]], () =>
          this.systemDatabase.deadLetterWorkflows([workflowID], claimedAttempts),
        );
        throw new DBOSMaxRecoveryAttemptsExceededError(workflowID, maxRecoveryAttempts);
      }
      // Only a PENDING row owns its outcome, so a row moved on since the claim would run for nothing.
      if (claimed.status !== StatusString.PENDING) {
        return new RetrievedHandle(workflowID, shardKey);
      }
      ires = {
        status: claimed.status,
        shouldExecuteOnThisExecutor: true,
        serialization: claimed.serialization,
      };
      serializationType = ires.serialization === DBOSPortableJSON.name() ? 'portable' : undefined;
    } else {
      ownerXid = randomUUID();
      try {
        if (callerID !== undefined && callerFunctionID !== undefined) {
          const now = Date.now();
          // The parent's key, like its token, is read from its context.
          ires = await bindShardKeys([[callerID, pctx.shardKey]], () =>
            this.systemDatabase.initChildWorkflowStatus(
              internalStatus,
              ownerXid,
              callerID,
              callerFunctionID,
              now,
              now,
              params.workflowIDReusePolicy,
            ),
          );
        } else {
          ires = await this.systemDatabase.initWorkflowStatus(
            internalStatus,
            ownerXid,
            undefined,
            params.workflowIDReusePolicy,
          );
        }
        serializationType = ires.serialization === DBOSPortableJSON.name() ? 'portable' : undefined;
      } catch (e) {
        // For 'return-existing' enqueues we don't pre-record the dedup error: the wrapper will
        // catch it, attach to the existing workflow, and record the child mapping itself.
        if (
          ((e instanceof DBOSQueueDuplicatedError && params.duplicationPolicy !== 'return-existing') ||
            e instanceof DBOSWorkflowIDInUseError) &&
          callerID !== undefined &&
          callerFunctionID !== undefined
        ) {
          const sererr = await serializeResError(e, this.serializer, undefined); // This is a step result
          await this.systemDatabase.recordOperationResult(
            callerID,
            callerFunctionID,
            internalStatus.workflowName,
            true,
            Date.now(),
            Date.now(),
            { error: sererr.serializedValue, serialization: sererr.serialization, ownerKey: pctx.shardKey },
          );
        }
        throw e;
      }
    }

    if (!ires.shouldExecuteOnThisExecutor || (params.queueName !== undefined && !params.executeWorkflow)) {
      return new RetrievedHandle(workflowID, shardKey);
    }

    // Only a run gets a span, as nothing but runWorkflow ends it.
    const span = this.tracer.startSpan(wfname, {
      status: StatusString.PENDING,
      operationUUID: workflowID,
      operationType: OperationType.WORKFLOW,
      operationName: wInfo?.name ?? wf.name,
      authenticatedUser,
      authenticatedRoles,
      assumedRole: pctx?.assumedRole ?? '',
    });
    const runningEntry = this.systemDatabase.registerRunningWorkflow(
      workflowID,
      params.queueName,
      params.enqueueOptions?.queuePartitionKey,
    );

    const usedDataSources = new Set<DataSourceTransactionHandler>();

    const eserializer = this.serializer;
    async function handleWorkflowError(
      err: Error,
      exec: DBOSExecutor,
    ): Promise<{ recorded: boolean; reviveError: () => Promise<Error> }> {
      // Record the error.
      const sererr = await serializeResErrorWithSerializer(err, eserializer, ires.serialization ?? null);
      internalStatus.error = sererr.serializedValue;
      internalStatus.status = StatusString.ERROR;
      await exec.deleteCompletedDataSourceCheckpoints(workflowID, ownerXid, usedDataSources);
      const recorded = await exec.systemDatabase.recordWorkflowError(workflowID, internalStatus, ownerXid);
      if (recorded) {
        exec.logger.error(err);
      } else {
        exec.logger.debug(err);
      }
      span.setStatus({ code: SpanStatusCode.ERROR, message: err.message });
      return {
        recorded,
        // deserializeResError can throw directly if the serialized error represents a portable workflow error.
        // Defer this until we check whether the error has been recorded.
        reviveError: () => deserializeResError(sererr.serializedValue, sererr.serialization, eserializer),
      };
    }

    // This run does not own the workflow's outcome: park the run and deliver
    // the recorded outcome through its own handle instead of the locally
    // computed one. The span reflects the adopted outcome — `cached` marks a
    // result served from the store rather than computed by this run, and the
    // final status overrides anything a caller stamped before parking.
    const adoptRecordedOutcome = async (warning: string): Promise<R> => {
      // Released first, so a parked run stops counting toward the local concurrency a re-dispatch needs.
      runningEntry.release();
      this.logger.warn(warning);
      try {
        // The workflow's row is known to have existed (this run was dispatched
        // from it), so fail fast if it is missing: a missing row means it was
        // deleted, not that it has yet to be inserted.
        const recordedResult = (await this.systemDatabase.awaitWorkflowResult(
          workflowID,
          undefined,
          undefined,
          undefined,
          undefined,
          /* failIfMissing */ true,
        ))!;
        span.setAttribute('cached', true);
        if (recordedResult.cancelled) {
          // awaitWorkflowResult reports a CANCELLED row from an awaiter's point
          // of view, but this outcome is delivered to the workflow's own handle:
          // report the workflow's cancellation.
          throw new DBOSWorkflowCancelledError(workflowID);
        }
        if (recordedResult.maxRecoveryAttemptsExceeded) {
          throw new DBOSMaxRecoveryAttemptsExceededError(workflowID, maxRecoveryAttempts);
        }
        const adopted = await DBOSExecutor.reviveResultOrError<R>(recordedResult, this.serializer);
        span.setStatus({ code: SpanStatusCode.OK });
        return adopted;
      } catch (e) {
        span.setStatus({ code: SpanStatusCode.ERROR, message: (e as Error).message });
        throw e;
      }
    };

    const notRecordedWarning = `Workflow ${workflowID} outcome was not recorded: the workflow is no longer owned by this execution. Waiting for the recorded outcome`;

    const runWorkflow = async () => {
      try {
        let result: R;
        // The warning to park under, set by whichever site found that this run
        // does not own the workflow's outcome.
        let pendingAdopt: string;

        // Execute the workflow.
        try {
          const callResult = await runWithTrace(span, async () => {
            return await runWithParentContext(
              pctx,
              {
                workflowTimeoutMS: undefined, // Becomes deadline
                deadlineEpochMS,
                workflowId: workflowID,
                ownerXid,
                usedDataSources,
                logger: this.ctxLogger,
                curWFFunctionId: undefined,
                activeStreamReads: 0,
                serializationType,
                authenticatedUser,
                authenticatedRoles,
                shardKey,
                // A child never inherits the shard key its caller set for its next workflow.
                shardKeyForNextWorkflow: undefined,
              },
              // The body starts with no caller's shard keys; its own lives on the context.
              () => withClearedShardKeyState(() => wf.call(params.target, ...args)),
            );
          });

          result = callResult!;

          const funcResult = await serializeFunctionInputOutputWithSerializer(
            result,
            [wfname, '<result>'],
            this.serializer,
            ires.serialization,
          );
          result = funcResult.deserialized;
          internalStatus.output = funcResult.stringified;
          internalStatus.status = StatusString.SUCCESS;
          await this.deleteCompletedDataSourceCheckpoints(workflowID, ownerXid, usedDataSources);
          const recorded = await this.systemDatabase.recordWorkflowOutput(workflowID, internalStatus, ownerXid);
          if (recorded) {
            span.setStatus({ code: SpanStatusCode.OK });
            return result;
          }
          pendingAdopt = notRecordedWarning;
        } catch (err) {
          if (err instanceof DBOSWorkflowSuspendedError && err.workflowID === workflowID) {
            // The workflow is parked in the database; free this slot and exit. Its handles wait on the recorded outcome.
            runningEntry.release();
            throw err;
          } else if (err instanceof DBOSWorkflowConflictError) {
            // This execution lost ownership of the workflow.
            pendingAdopt = `Workflow ${workflowID} is no longer owned by this execution. Waiting for the owner's recorded outcome`;
          } else if (err instanceof DBOSWorkflowCancelledError) {
            if (err.workflowID === workflowID) {
              // The run observed its own cancellation. Park the execution.
              // Of course this relies on the user not abusing DBOSWorkflowCancelledError to not hang.
              pendingAdopt = `Workflow ${workflowID} was cancelled during execution. Waiting for the recorded outcome`;
            } else {
              const e = new DBOSAwaitedWorkflowCancelledError(err.workflowID);
              const { recorded } = await handleWorkflowError(e, this);
              if (recorded) {
                throw e;
              }
              pendingAdopt = notRecordedWarning;
            }
          } else {
            const { recorded, reviveError } = await handleWorkflowError(err as Error, this);
            if (recorded) {
              // If we want to be consistent about what is thrown (stored result vs live)
              //  we would have to do this.  It is a breaking change in the sense that it
              //  is a behavior change, but it would "break" things that are already broken
              if (serializationType === 'portable') {
                throw await reviveError();
              }
              throw err;
            }
            pendingAdopt = notRecordedWarning;
          }
        }

        // Reached only when a refusal above set pendingAdopt.
        return await adoptRecordedOutcome(pendingAdopt);
      } finally {
        this.tracer.endSpan(span);
      }
    };

    // A run retries through outages even when launched from a background loop that has since stopped.
    const workflowPromise: Promise<R> = runWithoutAbortableDbRetries(() =>
      // The outcome writes run outside the body, so the workflow's key is bound here for them.
      withClearedShardKeyState(() => bindShardKeys([[workflowID, shardKey]], runWorkflow)),
    );
    this.systemDatabase.trackRunningWorkflow(workflowID, runningEntry, workflowPromise);

    // Return the normal handle that doesn't capture errors.
    return new InvokedHandle(workflowPromise, workflowID, shardKey);
  }

  /**
   * Execute a step function.
   * If it encounters any error, retry according to its configured retry policy until the maximum number of attempts is reached, then throw an DBOSError.
   * The step may execute many times, but once it is complete, it will not re-execute.
   */
  async callStepFunction<T extends unknown[], R>(
    stepFn: TypedAsyncFunction<T, R>,
    stepFnName: string | undefined,
    stepConfig: StepConfig | undefined,
    clsInst: object | null,
    ...args: T
  ): Promise<R> {
    stepFnName = stepFnName ?? stepFn.name ?? '<unnamed>';
    if (!stepConfig) {
      const stepReg = getFunctionRegistration(stepFn);
      stepConfig = stepReg?.stepConfig;
    }
    if (stepConfig === undefined) {
      throw new DBOSNotRegisteredError(stepFnName);
    }
    validateStepConfig(stepConfig, stepFnName);

    // Intentionally advance the function ID before any awaits, then work with a copy of the context.
    // A durably retried step also takes the IDs of its later attempts and backoff sleeps, whether or not they run.
    const funcID = functionIDGetIncrement(durableRetryReservedIDs(stepConfig));
    const lctx = { ...getCurrentContextStore()! };
    return await this.callStepFunctionAt(funcID, lctx, stepFn, stepFnName, stepConfig, clsInst, ...args);
  }

  /**
   * Execute a step function at a function ID already drawn from the workflow context `lctx`.
   * `stepConfig` must already be validated.
   */
  async callStepFunctionAt<T extends unknown[], R>(
    funcID: number,
    lctx: DBOSLocalCtx,
    stepFn: TypedAsyncFunction<T, R>,
    stepFnName: string,
    stepConfig: StepConfig,
    clsInst: object | null,
    ...args: T
  ): Promise<R> {
    if (stepConfig.durableRetries) {
      return await this.#callStepWithDurableRetries(funcID, lctx, stepFn, stepFnName, stepConfig, clsInst, args);
    }
    const startTime = Date.now();
    const wfid = lctx.workflowId!;

    const span = this.tracer.startSpan(stepFnName, {
      operationUUID: wfid,
      operationType: OperationType.STEP,
      operationName: stepFnName,
      authenticatedUser: lctx.authenticatedUser ?? '',
      assumedRole: lctx.assumedRole ?? '',
      authenticatedRoles: lctx.authenticatedRoles ?? [],
      retriesAllowed: stepConfig.retriesAllowed,
      intervalSeconds: stepConfig.intervalSeconds,
      maxAttempts: stepConfig.maxAttempts,
      backoffRate: stepConfig.backoffRate,
      timeoutMS: stepConfig.timeoutMS,
    });

    // For errors that propagate without being recorded as the step's outcome (e.g. workflow cancellation):
    // mark the span failed and end it before rethrowing.
    const endSpanAndRethrow = (e: unknown): never => {
      span.setStatus({ code: SpanStatusCode.ERROR, message: (e as Error).message });
      this.tracer.endSpan(span);
      throw e;
    };

    // Check if this execution previously happened, returning its original result if it did.
    const checkr = await this.systemDatabase
      .getOperationResultAndThrowIfCancelled(wfid, funcID)
      .catch(endSpanAndRethrow);
    if (checkr) {
      if (checkr.functionName !== stepFnName) {
        endSpanAndRethrow(new DBOSUnexpectedStepError(wfid, funcID, stepFnName, checkr.functionName ?? '?'));
      }
      const check = await DBOSExecutor.reviveResultOrError<R>(checkr, this.serializer).catch(endSpanAndRethrow);
      span.setAttribute('cached', true);
      span.setStatus({ code: SpanStatusCode.OK });
      this.tracer.endSpan(span);
      return check;
    }

    const maxAttempts = stepConfig.maxAttempts ?? 3;
    const timeoutMS = stepConfig.timeoutMS;
    let cancelWatch = this.systemDatabase.watchForCancellation(wfid);

    // An attempt that fails after the cancel signal fired ends the workflow, unless a resume has since reversed the cancel.
    const rethrowIfCancelled = async () => {
      if (cancelWatch.cancelled) await this.systemDatabase.checkIfCanceled(wfid).catch(endSpanAndRethrow);
    };

    // Run a single attempt of the step function.
    const invokeStepAttempt = (attemptNum: number | undefined): Promise<R> =>
      this.#invokeStepAttempt(span, lctx, funcID, stepFn, stepFnName, clsInst, args, timeoutMS, {
        maxAttempts,
        currentAttempt: attemptNum,
        getCancelSignal: () => cancelWatch.signal,
      });

    // Execute the step function.  If it throws an exception, retry with exponential backoff.
    // After reaching the maximum number of retries, throw an DBOSError.
    let result: R | DBOSNull = dbosNull;
    let err: Error | DBOSNull = dbosNull;
    const errors: Error[] = [];
    try {
      if (stepConfig.retriesAllowed) {
        let attemptNum = 0;
        const intervalSeconds: number = stepConfig.intervalSeconds ?? 1;
        const backoffRate = stepConfig.backoffRate ?? 2;
        const maxIntervalSeconds = stepConfig.maxIntervalSeconds ?? DEFAULT_MAX_RETRY_INTERVAL_SECONDS;
        this.#warnIfIntervalOverCap(stepConfig);
        while (result === dbosNull && attemptNum++ < (maxAttempts ?? 3)) {
          // Every delay, the first included, is capped at maxIntervalSeconds.
          const delaySeconds = retryDelaySeconds(intervalSeconds, backoffRate, maxIntervalSeconds, attemptNum - 1);
          // Outside the try so cancellation stops the retries; the replay read already checked before the first attempt
          if (attemptNum > 1) {
            await this.systemDatabase.checkIfCanceled(wfid).catch(endSpanAndRethrow);
            // The workflow is not cancelled, so a fired signal reports a reversed cancel: give this attempt a fresh one
            if (cancelWatch.cancelled) {
              cancelWatch.release();
              cancelWatch = this.systemDatabase.watchForCancellation(wfid);
            }
          }
          try {
            result = await invokeStepAttempt(attemptNum);
          } catch (error) {
            await rethrowIfCancelled();
            // Lost ownership parks the workflow, and a cancelled workflow stops: neither is recorded or retried.
            if (isUnrecordedStepError(error)) endSpanAndRethrow(error);
            const e = error as Error;
            if (stepConfig.shouldRetry) {
              try {
                const shouldRetry = await stepConfig.shouldRetry(e);
                if (!shouldRetry) {
                  err = e;
                  this.logger.warn(`Non-retryable error in step. Attempt ${attemptNum} of ${maxAttempts}. ${e.stack}`);
                  span.addEvent(
                    `Step attempt ${attemptNum + 1} failed`,
                    { retryIntervalSeconds: delaySeconds, error: e.message, shouldRetry: false },
                    performance.now(),
                  );
                  break;
                }
              } catch (retryError) {
                err = retryError as Error;
                this.logger.warn(
                  `Step retry predicate failed. Attempt ${attemptNum} of ${maxAttempts}. ${(err as Error).stack}`,
                );
                span.addEvent(
                  `Step retry predicate failed after attempt ${attemptNum + 1}`,
                  { error: e.message, shouldRetryError: (err as Error).message },
                  performance.now(),
                );
                break;
              }
            }
            errors.push(e);
            this.logger.warn(
              `Error in step being automatically retried. Attempt ${attemptNum} of ${maxAttempts}. ${e.stack}`,
            );
            span.addEvent(
              `Step attempt ${attemptNum + 1} failed`,
              { retryIntervalSeconds: delaySeconds, error: (error as Error).message },
              performance.now(),
            );
            if (attemptNum < maxAttempts) {
              if (!isSchedulableDelay(delaySeconds))
                endSpanAndRethrow(this.#unschedulableDelay(stepFnName, delaySeconds));
              // A timer fires after at most sleepConfig.maxTimeoutMS, so a longer delay waits in chunks.
              for (let remainingMS = delaySeconds * 1000; remainingMS > 0; remainingMS -= sleepConfig.maxTimeoutMS) {
                await sleepms(Math.min(remainingMS, sleepConfig.maxTimeoutMS));
              }
            }
          }
        }
      } else {
        try {
          result = await invokeStepAttempt(undefined);
        } catch (error) {
          await rethrowIfCancelled();
          if (isUnrecordedStepError(error)) endSpanAndRethrow(error);
          err = error as Error;
        }
      }
    } finally {
      cancelWatch.release();
    }

    // `result` can only be dbosNull when the step timed out
    if (result === dbosNull) {
      // Record the error, then throw it.
      err = err === dbosNull ? new DBOSMaxStepRetriesError(stepFnName, maxAttempts, errors) : err;
      const sererr = await serializeResErrorWithSerializer(err as Error, this.serializer, this.serializer.name());
      await this.systemDatabase.recordOperationResult(wfid, funcID, stepFnName, true, startTime, Date.now(), {
        error: sererr.serializedValue,
        serialization: sererr.serialization,
      });
      span.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
      this.tracer.endSpan(span);
      throw err as Error;
    } else {
      // Record the execution and return.
      const funcResult = await serializeFunctionInputOutput(result, [stepFnName, '<result>'], this.serializer);
      await this.systemDatabase.recordOperationResult(wfid, funcID, stepFnName, true, startTime, Date.now(), {
        output: funcResult.stringified,
        serialization: funcResult.sername,
      });
      span.setStatus({ code: SpanStatusCode.OK });
      this.tracer.endSpan(span);
      return funcResult.deserialized as R;
    }
  }

  /**
   * Run a single attempt of a step function at `stepID`, in its own step context.
   * If `timeoutMS` is set, race the attempt against a timer, firing the attempt's AbortSignal
   * (exposed as `DBOS.stepStatus.timeoutSignal`) so the step can cancel its underlying operation.
   * A timed-out attempt is abandoned: it has no path to record a result, and its eventual
   * settlement is discarded (Promise.race keeps the abandoned promise's rejection handled,
   * so it never surfaces as an unhandled rejection).
   */
  async #invokeStepAttempt<T extends unknown[], R>(
    span: DBOSSpan,
    lctx: DBOSLocalCtx,
    stepID: number,
    stepFn: TypedAsyncFunction<T, R>,
    stepFnName: string,
    clsInst: object | null,
    args: T,
    timeoutMS: number | undefined,
    status: { maxAttempts: number; currentAttempt: number | undefined; getCancelSignal: () => AbortSignal },
  ): Promise<R> {
    const timeoutAbort = timeoutMS === undefined ? undefined : new AbortController();
    let cresult: R | undefined;
    const attemptPromise = runWithTrace(span, async () => {
      const attempt = { ...status, timeoutSignal: timeoutAbort?.signal };
      await runInStepContext(lctx, stepID, attempt, async () => {
        const sf = stepFn as unknown as (...args: T) => Promise<R>;
        cresult = await sf.call(clsInst, ...args);
      });
    });
    if (timeoutMS === undefined) {
      await attemptPromise;
      return cresult!;
    }

    const timeoutError = new DBOSStepTimeoutError(stepFnName, timeoutMS);
    let timeoutID: ReturnType<typeof setTimeout> | undefined = undefined;
    const timeoutPromise = new Promise<never>((_, reject) => {
      timeoutID = setTimeout(() => {
        timeoutAbort!.abort(timeoutError);
        reject(timeoutError);
      }, timeoutMS);
    });
    try {
      await Promise.race([attemptPromise, timeoutPromise]);
      return cresult!;
    } finally {
      clearTimeout(timeoutID);
    }
  }

  /** Warn, once per step call, that the first retry delay is cut down to `maxIntervalSeconds`. */
  #warnIfIntervalOverCap(stepConfig: StepConfig) {
    const intervalSeconds = stepConfig.intervalSeconds ?? 1;
    const maxIntervalSeconds = stepConfig.maxIntervalSeconds ?? DEFAULT_MAX_RETRY_INTERVAL_SECONDS;
    if (intervalSeconds > maxIntervalSeconds) {
      this.logger.warn(
        `Step config interval exceeds maximum allowed interval, capped to ${maxIntervalSeconds} seconds!`,
      );
    }
  }

  /** The error for a retry delay no end time can hold: reachable only with an infinite `maxIntervalSeconds`. */
  #unschedulableDelay(stepFnName: string, delaySeconds: number): DBOSError {
    return new DBOSError(`Step ${stepFnName} cannot schedule a retry delay of ${delaySeconds} seconds`);
  }

  /**
   * Run a step with durable retries: attempt `k` (0-based) is checkpointed at its own step ID, `baseID + 2k`,
   * and the backoff sleep after a retried attempt at `baseID + 2k + 1`, so a recovered workflow resumes from
   * its last recorded attempt. On replay the recorded history decides; `shouldRetry` is not consulted.
   * `stepConfig` must already be validated, and the IDs up to `baseID + 2 * (maxAttempts - 1)` reserved.
   */
  async #callStepWithDurableRetries<T extends unknown[], R>(
    baseID: number,
    lctx: DBOSLocalCtx,
    stepFn: TypedAsyncFunction<T, R>,
    stepFnName: string,
    stepConfig: StepConfig,
    clsInst: object | null,
    args: T,
  ): Promise<R> {
    const wfid = lctx.workflowId!;
    const maxAttempts = stepConfig.maxAttempts ?? 3;
    // The errors of the attempts retried so far, for DBOSMaxStepRetriesError.
    const errors: Error[] = [];
    // All live attempts share one cancel watch, as with ordinary retries.
    const watch: { current?: CancellationWatch } = {};
    const state = { clsInst, args, errors, watch, warned: false };
    try {
      for (let k = 0; k < maxAttempts; k++) {
        const span = this.tracer.startSpan(stepFnName, {
          operationUUID: wfid,
          operationType: OperationType.STEP,
          operationName: stepFnName,
          authenticatedUser: lctx.authenticatedUser ?? '',
          assumedRole: lctx.assumedRole ?? '',
          authenticatedRoles: lctx.authenticatedRoles ?? [],
          retriesAllowed: stepConfig.retriesAllowed,
          intervalSeconds: stepConfig.intervalSeconds,
          maxAttempts: stepConfig.maxAttempts,
          backoffRate: stepConfig.backoffRate,
          timeoutMS: stepConfig.timeoutMS,
        });
        let outcome: { output: R } | { retried: Error; endTimeMs: number };
        try {
          outcome = await this.#durableStepAttempt(
            span,
            baseID + 2 * k,
            k,
            lctx,
            stepFn,
            stepFnName,
            stepConfig,
            state,
          );
        } catch (e) {
          span.setStatus({ code: SpanStatusCode.ERROR, message: (e as Error).message });
          this.tracer.endSpan(span);
          throw e;
        }
        if ('output' in outcome) {
          span.setStatus({ code: SpanStatusCode.OK });
          this.tracer.endSpan(span);
          return outcome.output;
        }
        // A retried attempt's span fails with the attempt's error.
        span.setStatus({ code: SpanStatusCode.ERROR, message: outcome.retried.message });
        this.tracer.endSpan(span);
        errors.push(outcome.retried);
        while (Date.now() < outcome.endTimeMs) {
          await sleepms(Math.min(outcome.endTimeMs - Date.now(), sleepConfig.maxTimeoutMS));
        }
        // The next attempt's replay read checks for cancellation.
      }
    } finally {
      watch.current?.release();
    }
    // The last attempt returns or throws.
    throw new DBOSError(`Step ${stepFnName} ran out of attempts without an outcome`);
  }

  /**
   * Replay or run attempt `k` (0-based) of a durably retried step at `attemptID`.
   * Returns the step's output, or the attempt's error and the end of the backoff wait when the attempt was retried;
   * throws the step's final error.
   */
  async #durableStepAttempt<T extends unknown[], R>(
    span: DBOSSpan,
    attemptID: number,
    k: number,
    lctx: DBOSLocalCtx,
    stepFn: TypedAsyncFunction<T, R>,
    stepFnName: string,
    stepConfig: StepConfig,
    state: {
      clsInst: object | null;
      args: T;
      errors: Error[];
      watch: { current?: CancellationWatch };
      warned: boolean;
    },
  ): Promise<{ output: R } | { retried: Error; endTimeMs: number }> {
    const wfid = lctx.workflowId!;
    const maxAttempts = stepConfig.maxAttempts ?? 3;
    const attemptNum = k + 1; // 1-based, as DBOS.stepStatus.currentAttempt
    const label = `attempt ${attemptNum} of ${maxAttempts}`;
    const isLast = attemptNum === maxAttempts;

    // Replay: also the check for cancellation before a live attempt.
    const recorded = await this.systemDatabase.getOperationResultAndThrowIfCancelled(wfid, attemptID);
    if (recorded) {
      if (recorded.functionName !== stepFnName) {
        throw new DBOSUnexpectedStepError(wfid, attemptID, stepFnName, recorded.functionName ?? '?');
      }
      span.setAttribute('cached', true);
      if (!recorded.error) {
        return { output: await DBOSExecutor.reviveResultOrError<R>(recorded, this.serializer) };
      }
      let error: Error;
      try {
        error = await reviveResError(recorded.error, recorded.serialization ?? null, this.serializer);
      } catch (cause) {
        throw new DBOSUnserializableStepError(
          stepFnName,
          attemptID,
          `${label} has a recorded error that can no longer be deserialized (${describeError(cause)}). ` +
            `Was its error class or the serializer changed?`,
          // A custom serializer's decode error need not serialize, so it too stays off `cause`.
          cause,
        );
      }
      // A recorded backoff sleep is what marks the failed attempt as retried.
      const sleep = isLast
        ? undefined
        : await this.systemDatabase.getOperationResultAndThrowIfCancelled(wfid, attemptID + 1);
      if (!sleep) throw error;
      if (sleep.functionName !== DBOS_FUNCNAME_SLEEP) {
        throw new DBOSUnexpectedStepError(wfid, attemptID + 1, DBOS_FUNCNAME_SLEEP, sleep.functionName ?? '?');
      }
      const endTimeMs = await deserializeValue(sleep.output ?? null, sleep.serialization ?? null, this.serializer);
      if (typeof endTimeMs !== 'number' || !Number.isFinite(endTimeMs)) {
        throw new DBOSError(
          `Step ${stepFnName} (step ID ${attemptID + 1}) has a recorded backoff sleep with no valid end time: ${String(sleep.output)}`,
        );
      }
      return { retried: error, endTimeMs };
    }

    // The workflow is not cancelled, so a fired signal reports a reversed cancel: give this attempt a fresh one.
    if (state.watch.current?.cancelled) {
      state.watch.current.release();
      state.watch.current = undefined;
    }
    const cancelWatch = (state.watch.current ??= this.systemDatabase.watchForCancellation(wfid));
    if (!state.warned) {
      this.#warnIfIntervalOverCap(stepConfig);
      state.warned = true;
    }
    const startTime = Date.now();
    let output: R;
    try {
      output = await this.#invokeStepAttempt(
        span,
        lctx,
        attemptID,
        stepFn,
        stepFnName,
        state.clsInst,
        state.args,
        stepConfig.timeoutMS,
        { maxAttempts, currentAttempt: attemptNum, getCancelSignal: () => cancelWatch.signal },
      );
    } catch (thrown) {
      // An attempt that fails after the cancel signal fired ends the workflow, unless a resume has since reversed the cancel.
      if (cancelWatch.cancelled) await this.systemDatabase.checkIfCanceled(wfid);
      // Lost ownership parks the workflow, and a cancelled workflow stops: neither is recorded or retried.
      if (isUnrecordedStepError(thrown)) throw thrown;
      const error = thrown as Error;

      // The final error, when this attempt is not retried.
      let final: Error | undefined = undefined;
      let culprit = error;
      if (stepConfig.shouldRetry) {
        try {
          if (!(await stepConfig.shouldRetry(error))) {
            final = error;
            this.logger.warn(`Non-retryable error in step. Attempt ${attemptNum} of ${maxAttempts}. ${error.stack}`);
            span.addEvent(
              `Step attempt ${attemptNum + 1} failed`,
              { error: error.message, shouldRetry: false },
              performance.now(),
            );
          }
        } catch (retryError) {
          // The predicate's error is the step's outcome.
          final = culprit = retryError as Error;
          this.logger.warn(`Step retry predicate failed. Attempt ${attemptNum} of ${maxAttempts}. ${final.stack}`);
          span.addEvent(
            `Step retry predicate failed after attempt ${attemptNum + 1}`,
            { error: error.message, shouldRetryError: final.message },
            performance.now(),
          );
        }
      }
      if (final === undefined && isLast) {
        final = new DBOSMaxStepRetriesError(stepFnName, maxAttempts, [...state.errors, error]);
      }

      let serialized: { serializedValue: string | null; serialization: string | null };
      try {
        serialized = await serializeResErrorWithSerializer(final ?? error, this.serializer, this.serializer.name());
        // Read it back too: replay must be able to decode what is recorded.
        await reviveResError(serialized.serializedValue, serialized.serialization, this.serializer);
      } catch (cause) {
        const unserializable = new DBOSUnserializableStepError(
          stepFnName,
          attemptID,
          `${label} threw ${describeError(culprit)}, which cannot be checkpointed (${describeError(cause)}). ` +
            `Durable retries record every attempt's error, so it must survive serialization; ` +
            `throw a serializable error to retry durably.`,
          // Kept off `cause`, which would be serialized with it: the workflow must be able to record this error.
          culprit,
        );
        try {
          serialized = await serializeResErrorWithSerializer(unserializable, this.serializer, this.serializer.name());
        } catch {
          // Not even this one can be recorded: raise it unrecorded.
          throw unserializable;
        }
        final = unserializable;
      }

      if (final !== undefined) {
        await this.systemDatabase.recordOperationResult(wfid, attemptID, stepFnName, true, startTime, Date.now(), {
          error: serialized.serializedValue,
          serialization: serialized.serialization,
        });
        throw final;
      }

      const delaySeconds = retryDelaySeconds(
        stepConfig.intervalSeconds ?? 1,
        stepConfig.backoffRate ?? 2,
        stepConfig.maxIntervalSeconds ?? DEFAULT_MAX_RETRY_INTERVAL_SECONDS,
        k,
      );
      // Raised unrecorded: the end time could not be stored.
      if (!isSchedulableDelay(delaySeconds)) throw this.#unschedulableDelay(stepFnName, delaySeconds);
      this.logger.warn(`Error in step being durably retried. Attempt ${attemptNum} of ${maxAttempts}. ${error.stack}`);
      span.addEvent(
        `Step attempt ${attemptNum + 1} failed`,
        { retryIntervalSeconds: delaySeconds, error: error.message },
        performance.now(),
      );
      const endTimeMs = await this.systemDatabase.recordStepRetry(
        wfid,
        attemptID,
        stepFnName,
        startTime,
        { error: serialized.serializedValue, serialization: serialized.serialization },
        delaySeconds * 1000,
      );
      return { retried: error, endTimeMs };
    }

    const funcResult = await serializeFunctionInputOutput(output, [stepFnName, '<result>'], this.serializer);
    await this.systemDatabase.recordOperationResult(wfid, attemptID, stepFnName, true, startTime, Date.now(), {
      output: funcResult.stringified,
      serialization: funcResult.sername,
    });
    return { output: funcResult.deserialized };
  }

  /**
   * Wait for a workflow to emit an event, then return its value.
   */
  async getEvent<T>(
    workflowUUID: string,
    key: string,
    timeoutSeconds: number = DBOSExecutor.defaultNotificationTimeoutSec,
    pollingIntervalMs?: number,
  ): Promise<T | null> {
    const evt = await this.systemDatabase.getEvent(workflowUUID, key, timeoutSeconds, undefined, pollingIntervalMs);
    return (await deserializeValue(evt.serializedValue, evt.serialization, this.serializer)) as T;
  }

  /**
   * Fork a workflow.
   * The forked workflow will be assigned a new ID.
   */
  forkWorkflow(
    workflowID: string,
    startStep: number,
    options: {
      newWorkflowID?: string;
      applicationVersion?: string;
      timeoutMS?: number;
      queueName?: string;
      queuePartitionKey?: string;
      replacementChildren?: Record<string, string>;
    } = {},
    client?: PoolClient,
  ): Promise<string> {
    return forkWorkflow(this.systemDatabase, workflowID, startStep, options, client);
  }

  /** Clear the checkpoints of the data sources this execution called, committing only while it still owns the workflow. */
  async deleteCompletedDataSourceCheckpoints(
    workflowID: string,
    ownerXid: string,
    usedDataSources: Set<DataSourceTransactionHandler>,
  ): Promise<void> {
    if (usedDataSources.size === 0) return;
    await deleteCompletedDataSourceCheckpoints(this.systemDatabase, usedDataSources, workflowID, ownerXid, this.logger);
  }

  /**
   * Rewind a workflow: drop its history from `startStep` onwards and re-enqueue it
   * under the same ID. Every data source registered in this process is rewound with
   * it, so no checkpoint survives to be replayed as a result.
   */
  rewindWorkflow(
    workflowID: string,
    startStep: number,
    options: {
      applicationVersion?: string;
      queueName?: string;
      queuePartitionKey?: string;
    } = {},
  ): Promise<void> {
    return rewindWorkflow(this.systemDatabase, [...transactionalDataSources.values()], workflowID, startStep, options);
  }

  /** A rewind's work outside the system database, on every data source registered in this process. */
  dropRewoundDataSourceCheckpoints(workflowID: string, startStep: number): Promise<void> {
    return dropRewoundDataSourceCheckpoints(
      this.systemDatabase,
      [...transactionalDataSources.values()],
      workflowID,
      startStep,
    );
  }

  /** Rewind each workflow from its own start step, all or nothing. */
  rewindWorkflows(
    workflowIDs: string[],
    startSteps: number[],
    options: {
      applicationVersion?: string;
      queueName?: string;
      queuePartitionKey?: string;
    } = {},
  ): Promise<void> {
    return rewindWorkflows(
      this.systemDatabase,
      [...transactionalDataSources.values()],
      workflowIDs,
      startSteps,
      options,
    );
  }

  /**
   * Retrieve a handle for a workflow UUID.
   */
  retrieveWorkflow<R>(workflowID: string, shardKey?: string): WorkflowHandle<R> {
    return new RetrievedHandle(workflowID, shardKey);
  }

  async runInternalStep<T>(
    callback: () => Promise<T>,
    functionName: string,
    workflowID: string,
    functionID: number,
    childWfId?: string,
  ): Promise<T> {
    const startTime = Date.now();
    const result = await this.systemDatabase.getOperationResultAndThrowIfCancelled(workflowID, functionID);
    if (result) {
      if (result.functionName !== functionName) {
        throw new DBOSUnexpectedStepError(workflowID, functionID, functionName, result.functionName!);
      }
      return await DBOSExecutor.reviveResultOrError<T>(result, this.serializer);
    }
    try {
      const output: T = await callback();
      const funcOutput = await serializeFunctionInputOutput(output, [functionName, '<result>'], this.serializer);
      await this.systemDatabase.recordOperationResult(
        workflowID,
        functionID,
        functionName,
        true,
        startTime,
        Date.now(),
        {
          output: funcOutput.stringified,
          childWorkflowID: childWfId,
        },
      );
      return funcOutput.deserialized;
    } catch (e) {
      if (e instanceof DBOSWorkflowCancelledError && e.workflowID === workflowID) {
        // The calling workflow's own cancellation interrupted the step; it did not
        // complete. Don't checkpoint it, so a resumed workflow re-executes it.
        throw e;
      }
      if (e instanceof DBOSWorkflowSuspendedError && e.workflowID === workflowID) {
        // The calling workflow parked inside the step (getResult or waitFirst with suspend); its replay runs the step again.
        throw e;
      }
      await this.systemDatabase.recordOperationError(workflowID, functionID, functionName, startTime, e, childWfId);
      throw e;
    }
  }

  async getWorkflowStatus(workflowID: string, callerID?: string, callerFN?: number): Promise<WorkflowStatus | null> {
    // use sysdb getWorkflowStatus directly in order to support caller ID/FN params
    const status = await this.systemDatabase.getWorkflowStatus(workflowID, callerID, callerFN);
    return status ? await toWorkflowStatus(status, this.serializer) : null;
  }

  async listWorkflows(input: GetWorkflowsInput): Promise<WorkflowStatus[]> {
    return listWorkflows(this.systemDatabase, input);
  }

  async listQueuedWorkflows(input: GetWorkflowsInput): Promise<WorkflowStatus[]> {
    return listQueuedWorkflows(this.systemDatabase, input);
  }

  async listWorkflowSteps(
    workflowID: string,
    loadOutput: boolean = true,
    options?: ListWorkflowStepsOptions,
  ): Promise<StepInfo[] | undefined> {
    return listWorkflowSteps(this.systemDatabase, workflowID, loadOutput, options);
  }

  /* INTERNAL HELPERS */
  /**
   * A recovery process that by default runs during executor init time.
   * It returns all workflows that were executing when the previous executor failed to a queue, which re-dispatches them.
   */
  async recoverPendingWorkflows(
    executorIDs: string[] = ['local'],
    appVersion?: string,
  ): Promise<WorkflowHandle<unknown>[]> {
    const recovered = await this.recoverExecutorWorkflows(executorIDs, appVersion);
    return recovered.map(({ workflowID, shardKey }) => this.retrieveWorkflow(workflowID, shardKey));
  }

  /** Re-enqueue the given executors' PENDING workflows, from `appVersion` only if given, and return those re-enqueued. */
  async recoverExecutorWorkflows(executorIDs: string[], appVersion?: string): Promise<RecoveredWorkflow[]> {
    const allRecovered: RecoveredWorkflow[] = [];
    for (const execID of executorIDs) {
      this.logger.debug(`Recovering workflows assigned to executor: ${execID}`);
      const recovered = await this.systemDatabase.reenqueueWorkflowsForRecovery(
        execID,
        appVersion,
        INTERNAL_QUEUE_NAME,
      );
      const from = appVersion === undefined ? '' : ` from application version ${appVersion}`;
      if (recovered.length > 0) {
        this.logger.info(`Recovering ${recovered.length} workflows for executor ${execID}${from}`);
      } else {
        this.logger.info(`No workflows to recover for executor ${execID}${from}`);
      }
      allRecovered.push(...recovered);
    }
    return allRecovered;
  }

  async initEventReceivers(listenQueues: string[] | null) {
    await this.receiversLock.runExclusive(() => this.initEventReceiversUnlocked(listenQueues));
  }

  async deactivateEventReceivers() {
    await this.receiversLock.runExclusive(() => this.deactivateEventReceiversUnlocked());
  }

  /** Caller must hold receiversLock. */
  async initEventReceiversUnlocked(listenQueues: string[] | null) {
    if (this.#eventReceiversActive) return;
    this.#eventReceiversActive = true;
    this.#wfqEnded = wfQueueRunner.dispatchLoop(this, listenQueues, this.config.maxConcurrentQueueDispatches);
    // Background jobs and the scheduler outlive deactivateEventReceivers until stopBackgroundJobs, so a restart must not start them again.
    if (!this.#backgroundJobsAbort) {
      this.#backgroundJobsAbort = new AbortController();
      this.#backgroundJobsEnded = backgroundJobsLoop(
        this.systemDatabase,
        this.logger,
        this.#backgroundJobsAbort.signal,
        this.backgroundLease,
      );
      await this.#scheduler.initialize();
    }

    for (const lcl of getLifecycleListeners()) {
      await lcl.initialize?.();
    }
  }

  /** Caller must hold receiversLock. */
  async deactivateEventReceiversUnlocked() {
    if (!this.#eventReceiversActive) return;
    this.#eventReceiversActive = false;
    this.logger.debug('Deactivating lifecycle listeners');
    for (const lcl of getLifecycleListeners()) {
      try {
        await lcl.destroy?.();
      } catch (err) {
        const e = err as Error;
        this.logger.warn(`Error destroying lifecycle listener: ${e.message}`);
      }
    }
    this.logger.debug('Deactivating queue runner');
    try {
      wfQueueRunner.stop();
      await this.#wfqEnded;
    } catch (err) {
      const e = err as Error;
      this.logger.warn(`Error destroying wf queue runner: ${e.message}`);
    }
  }

  /** Fetch the claimed workflows' statuses in as few round trips as possible, then dispatch each. */
  async dispatchDequeuedWorkflows(workflowIDs: string[], ownerXid: string): Promise<void> {
    let statuses: Map<string, WorkflowStatusInternal>;
    try {
      statuses = await this.systemDatabase.getWorkflowStatuses(workflowIDs);
    } catch (e) {
      // A failed batch must not strand every claim in it: each ID is re-read on its own below.
      this.logger.warn(`Error fetching dequeued workflow statuses: ${(e as Error).message}`);
      statuses = new Map();
    }
    for (const workflowID of workflowIDs) {
      try {
        const status = statuses.get(workflowID) ?? (await this.systemDatabase.getWorkflowStatus(workflowID));
        if (!status) {
          throw new DBOSError(`workflow status not found`);
        }
        await this.executeDequeuedWorkflow(status, ownerXid);
      } catch (e) {
        this.logger.warn(`Could not execute workflow with id ${workflowID}: ${(e as Error).message}`);
      }
    }
  }

  /**
   * Run a workflow the queue has just claimed, from its persisted status.
   *
   * Deliberately skips initWorkflowStatus: the claim already wrote everything it would
   * (PENDING, executor, deadline, recovery_attempts) and this status was read back from
   * that row, so re-upserting it only rewrites the columns it just read.
   *
   * `ownerXid` is the token the claim wrote, never re-read from the row: a later claim's token there is not ours.
   */
  async executeDequeuedWorkflow(wfStatus: WorkflowStatusInternal, ownerXid: string): Promise<WorkflowHandle<unknown>> {
    const workflowID = wfStatus.workflowUUID;
    if (!wfStatus.input) {
      this.logger.error(`Failed to find inputs for workflowUUID: ${workflowID}`);
      throw new DBOSError(`Failed to find inputs for workflow UUID: ${workflowID}`);
    }
    let inputs: unknown[];
    try {
      inputs = await deserializePositionalArgs(wfStatus.input, wfStatus.serialization, this.serializer);
    } catch (err) {
      // If deserialization fails, record the error on the workflow
      // so it transitions to ERROR instead of being stuck in PENDING.
      this.logger.error(`Failed to deserialize inputs for workflow ${workflowID}: ${(err as Error).message}`);
      const sererr = await serializeResErrorWithSerializer(err as Error, this.serializer, wfStatus.serialization);
      await bindShardKeys([[workflowID, wfStatus.shardKey]], () =>
        this.systemDatabase.recordWorkflowError(workflowID, { ...wfStatus, error: sererr.serializedValue }, ownerXid),
      );
      throw err;
    }
    const recoverCtx = this.#getRecoveryContext(workflowID, wfStatus);

    const { methReg, configuredInst, objectClass } = this.#getFunctionInfoFromWFStatus(wfStatus);

    if (wfStatus.objectName !== undefined && (!objectClass || wfStatus.objectID === undefined)) {
      this.logger.error(`Cannot find durable object '${wfStatus.objectName}' for ID ${workflowID}`);
      throw new DBOSNotRegisteredError(
        wfStatus.objectName,
        `Durable object '${wfStatus.objectName}' is not registered; did you change your code?`,
      );
    }

    // A named instance this process never constructed would otherwise run the workflow with a null `this`.
    if (wfStatus.workflowConfigName && !configuredInst) {
      this.logger.error(
        `Cannot find configured instance '${wfStatus.workflowConfigName}' of class '${wfStatus.workflowClassName}' for ID ${workflowID}`,
      );
      throw new DBOSNotRegisteredError(
        wfStatus.workflowConfigName,
        `Configured class instance '${wfStatus.workflowClassName}/${wfStatus.workflowConfigName}' is not registered; did you change your code?`,
      );
    }

    const enqueueOptions =
      wfStatus.queuePartitionKey !== undefined ? { queuePartitionKey: wfStatus.queuePartitionKey } : undefined;

    if (methReg?.workflowConfig) {
      let target: ConfiguredInstance | DurableObject | null = configuredInst;
      if (objectClass) {
        try {
          target = objectClass.ref(wfStatus.objectID!);
        } catch (err) {
          // A failing constructor fails the workflow, rather than leaving it PENDING and holding its partition.
          this.logger.error(
            `Workflow ${workflowID}: could not rebuild durable object '${wfStatus.objectName}' ('${wfStatus.objectID}'): ${(err as Error).message}`,
          );
          const sererr = await serializeResErrorWithSerializer(err as Error, this.serializer, wfStatus.serialization);
          await bindShardKeys([[workflowID, wfStatus.shardKey]], () =>
            this.systemDatabase.recordWorkflowError(
              workflowID,
              { ...wfStatus, error: sererr.serializedValue },
              ownerXid,
            ),
          );
          throw err;
        }
      }
      return await runWithTopContext(recoverCtx, async () => {
        return await this.workflow(
          methReg.registeredFunction as UntypedAsyncFunction,
          {
            workflowUUID: workflowID,
            target,
            queueName: wfStatus.queueName,
            enqueueOptions,
            executeWorkflow: true,
            deadlineEpochMS: wfStatus.deadlineEpochMS,
            dequeuedStatus: wfStatus,
            ownerXid,
            shardKey: wfStatus.shardKey,
          },
          ...inputs,
        );
      });
    }

    throw new DBOSError(
      `Cannot find workflow function for ID ${workflowID}, class '${wfStatus.workflowClassName}', function '${wfStatus.workflowName}'; did you change your code?`,
    );
  }

  #getRecoveryContext(_workflowID: string, status: WorkflowStatusInternal): DBOSLocalCtx {
    // Note: this doesn't inherit the original parent context's span.
    const oc: DBOSLocalCtx = {};
    oc.authenticatedUser = status.authenticatedUser;
    oc.authenticatedRoles = status.authenticatedRoles;
    oc.assumedRole = status.assumedRole;
    oc.serializationType = status.serialization === DBOSPortableJSON.name() ? 'portable' : undefined;
    return oc;
  }

  /**
    An application's version is computed from a hash of the source of its workflows.
    This is guaranteed to be stable given identical source code because it uses an MD5 hash
    and because it iterates through the workflows in sorted order.
    This way, if the app's workflows are updated (which would break recovery), its version changes.
    App version can be manually set through the DBOS__APPVERSION environment variable.
    The application name is hashed in too, so peers built from one source do not collide.
   */
  computeAppVersion(): string {
    const hasher = crypto.createHash('md5');
    const sortedWorkflowSource = Array.from(getAllRegisteredFunctions())
      .filter((e) => e.workflowConfig)
      .map((i) => i.origFunction.toString())
      .sort();
    // Different DBOS versions should produce different hashes.
    sortedWorkflowSource.push(globalParams.dbosVersion);
    sortedWorkflowSource.push(globalParams.appName ?? '');
    for (const sourceCode of sortedWorkflowSource) {
      hasher.update(sourceCode);
    }
    return hasher.digest('hex');
  }
}

/** An error's class and message, for a message about it. */
function describeError(e: unknown): string {
  if (!(e instanceof Error)) return String(e);
  const cls = e.constructor?.name && e.constructor.name !== 'Error' ? e.constructor.name : e.name;
  return `${cls}: ${e.message}`;
}

/** Whether a retry delay ends at a representable epoch-ms time (an infinite or astronomically long one does not). */
function isSchedulableDelay(delaySeconds: number): boolean {
  return Number.isFinite(delaySeconds) && Date.now() + delaySeconds * 1000 <= Number.MAX_SAFE_INTEGER;
}

/**
 * Errors a step attempt passes through unrecorded and unretried, whatever its retry policy:
 * lost ownership parks the workflow, and a cancelled workflow stops.
 */
function isUnrecordedStepError(e: unknown): boolean {
  return e instanceof DBOSWorkflowConflictError || e instanceof DBOSWorkflowCancelledError;
}
