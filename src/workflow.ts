import { ConfiguredInstance } from './decorators';
import type { DurableObject } from './durable_object';
import { registerSerializationRecipe } from './serialization';
import {
  awaitRecordedResult,
  DBOS,
  getResultInternal,
  prepareResultSuspend,
  resolvePollingIntervalMs,
  runInternalStep,
  type WorkflowHandleGetResultOptions,
} from './dbos';
import { DuplicationPolicy, InternalEnqueueOptions } from './system_database';
import { DBOSError, DBOSWorkflowSuspendedError } from './error';
import { bindShardKeys } from './shard_keys';

/**
 * Validate that custom workflow attributes, if provided, are a plain key-value object that
 * can be serialized to JSON for storage in the JSONB `attributes` column. A key-value object
 * is required because attributes are queried with the `@>` containment filter; scalars and
 * arrays would store but never match meaningfully. Called at the workflow-creation entry
 * points (`startWorkflow`/enqueue) so invalid input fails fast at the call site rather than
 * surfacing as a database error at insert time.
 */
export function validateWorkflowAttributes(attributes: unknown): void {
  if (attributes === undefined || attributes === null) {
    return;
  }
  if (typeof attributes !== 'object' || Array.isArray(attributes)) {
    throw new DBOSError(
      `Invalid workflow attributes: must be a key-value object, got ${
        Array.isArray(attributes) ? 'array' : typeof attributes
      }.`,
    );
  }
  let serialized: string;
  try {
    serialized = JSON.stringify(attributes);
  } catch (e) {
    throw new DBOSError(`Invalid workflow attributes: must be JSON-serializable. ${(e as Error).message}`);
  }
  // JSON.stringify silently drops keys whose values are functions or undefined, and returns
  // "{}" for objects with no serializable keys (e.g. a class instance). Reject these rather
  // than store an empty object that does not reflect what the caller passed.
  if (serialized === '{}' && Object.keys(attributes).length > 0) {
    throw new DBOSError('Invalid workflow attributes: object has no JSON-serializable properties.');
  }
}

export function validateWorkflowAttributesUpdate(attributes: unknown, merge: boolean): void {
  if (attributes === undefined) {
    throw new DBOSError('Invalid workflow attributes: must be a key-value object or null, got undefined.');
  }
  validateWorkflowAttributes(attributes);
  if (merge && attributes === null) {
    throw new DBOSError('Cannot merge null into workflow attributes');
  }
}

/** On a workflow ID already in use: 'return-existing' (default) attaches to it; 'reject' throws an error `isWorkflowIDInUseError` matches. */
export type WorkflowIDReusePolicy = 'return-existing' | 'reject';

export interface WorkflowParams {
  workflowUUID?: string;
  // The object a method workflow runs on: a configured instance or a durable object ref.
  target?: ConfiguredInstance | DurableObject | null;
  queueName?: string;
  executeWorkflow?: boolean; // If queueName is set, this will not be run unless executeWorkflow is true.
  timeoutMS?: number | null;
  deadlineEpochMS?: number;
  enqueueOptions?: InternalEnqueueOptions; // Options for the workflow queue
  // How to react to a collision on `enqueueOptions.deduplicationID`. When 'return-existing', the
  // executor skips its dedup-error pre-recording at the parent's funcID — the wrapper records the
  // child mapping itself after attaching to the existing workflow.
  duplicationPolicy?: DuplicationPolicy;
  workflowIDReusePolicy?: WorkflowIDReusePolicy;
  // Custom key-value attributes to attach to the workflow at creation. Not inherited by child workflows.
  workflowAttributes?: Record<string, unknown>;
  // Authentication to record on the workflow, overriding the ambient context.
  authenticatedUser?: string;
  authenticatedRoles?: string[];
  // The shard key the workflow lives under; required on a sharded system database.
  shardKey?: string;
}

export const DEFAULT_MAX_RECOVERY_ATTEMPTS = 100;

export type WorkflowSerializationFormat = undefined | 'native' | 'portable';

/**
 * An object with a `parse` method that validates and optionally transforms input.
 * Compatible with Zod schemas, AJV wrappers, or any custom validator.
 */
export interface InputSchema {
  /** Validate (and optionally transform) workflow input arguments.
   *  Receives the arguments as an array (tuple). Should throw on validation failure.
   *  Return the validated/transformed arguments array. */
  parse(input: unknown): unknown;
}

/**
 * Configuration for `DBOS.workflow` functions
 */
export interface WorkflowConfig {
  /** Maximum number of recovery attempts to make on workflow function, before sending to dead-letter queue */
  maxRecoveryAttempts?: number;
  /** Name to use */
  name?: string;
  /** Default serialization to use */
  serialization?: WorkflowSerializationFormat;
  /** Schema for validating and transforming workflow input arguments.
   *  Must have a `.parse()` method (compatible with Zod, AJV wrappers, etc.).
   *  The schema receives the arguments as an array (tuple) and should return
   *  the validated/transformed array. Runs before the workflow function on
   *  every invocation (direct call, queue dispatch, and recovery). */
  inputSchema?: InputSchema;
  /**
   * Whether auto-upgrade moves pending instances of this workflow to the latest application version.
   * Unset, the workflow follows the `autoUpgrade` flag in DBOSConfig.
   * Set to `true` to enroll it independently of DBOSConfig.autoUpgrade, and set to `false` to opt it out when DBOSConfig.autoUpgrade is true.
   * Requires Transact Enterprise.
   */
  autoUpgrade?: boolean;
}

export interface WorkflowStatus {
  // The workflow ID
  readonly workflowID: string;
  // The status of the workflow.  One of PENDING, SUCCESS, ERROR, ENQUEUED, DELAYED, SUSPENDED, CANCELLED, or MAX_RECOVERY_ATTEMPTS_EXCEEDED.
  readonly status: string;
  // The name of the workflow function.
  readonly workflowName: string;
  // The name of the workflow's class, if any.
  readonly workflowClassName: string;
  // The name with which the workflow's class instance was configured, if any.
  readonly workflowConfigName?: string;
  // If the workflow was enqueued, the name of the queue.
  readonly queueName?: string;

  // The user who ran the workflow, if set.
  readonly authenticatedUser?: string;
  // The role used to run the workflow, if set.
  readonly assumedRole?: string;
  // All roles the authenticated user has, if set.
  readonly authenticatedRoles?: string[];

  // The deserialized workflow inputs.
  readonly input?: unknown[];
  // The workflow's deserialized output, if any.
  readonly output?: unknown;
  // The error thrown by the workflow, if any.
  readonly error?: unknown;

  // The ID of the executor (process) that most recently executed this workflow.
  readonly executorId?: string;
  // The application version on which this workflow started.
  readonly applicationVersion?: string;
  // The owning application; undefined if unclaimed, in which case any application may run it.
  readonly applicationName?: string;

  // Workflow start time, as a UNIX epoch timestamp in milliseconds
  readonly createdAt: number;
  // Last time the workflow status was updated, as a UNIX epoch timestamp in milliseconds. For a completed workflow, this is the workflow completion timestamp.
  readonly updatedAt?: number;

  // The timeout specified for this workflow, if any. Timeouts are start-to-close.
  readonly timeoutMS?: number;
  // The deadline at which this workflow times out, if any. Not set until the workflow begins execution.
  readonly deadlineEpochMS?: number;
  // Unique queue deduplication ID, if any. Deduplication IDs are unset when the workflow completes.
  readonly deduplicationID?: string;
  // Priority of the workflow on a queue, 0 ~ 2,147,483,647. Default 0 (highest priority).
  readonly priority: number;
  // If this workflow is enqueued on a partitioned queue, its partition key
  readonly queuePartitionKey?: string;
  // If this workflow was enqueued, the time it was dequeued (started execution), as a UNIX epoch timestamp in milliseconds.
  readonly dequeuedAt?: number;
  // If this workflow is delayed, the time at which it will transition to ENQUEUED, as a UNIX epoch timestamp in milliseconds.
  readonly delayUntilEpochMS?: number;
  // The time the workflow completed (transitioned to SUCCESS, ERROR, or CANCELLED), as a UNIX epoch timestamp in milliseconds.
  // Undefined if the workflow has not completed.
  readonly completedAt?: number;

  // If this workflow was forked from another, that workflow's ID.
  readonly forkedFrom?: string;
  // Whether this workflow has been forked from by another workflow.
  readonly wasForkedFrom?: boolean;
  // If this workflow was started by another workflow, that workflow's ID.
  readonly parentWorkflowID?: string;

  // Custom key-value attributes attached to the workflow at creation, if any.
  readonly attributes?: Record<string, unknown>;

  // If this workflow was enqueued by a named schedule, that schedule's name.
  readonly scheduleName?: string;

  // The shard key the workflow lives under; undefined on an unsharded database.
  readonly shardKey?: string;
  // The parent workflow's shard key; undefined on an unsharded database.
  readonly parentShardKey?: string;

  // The durable object this workflow method runs on, if any.
  readonly objectName?: string;
  readonly objectID?: string;

  // INTERNAL
  // The number of times this workflow has been started.
  readonly recoveryAttempts?: number;
}

export interface GetWorkflowsInput {
  workflowIDs?: string[]; // Retrieve workflows with these IDs.
  workflowName?: string | string[]; // Retrieve workflows with this name (or any of these names).
  status?: WorkflowStatusString | WorkflowStatusString[]; // Retrieve workflows with this status (or any of these statuses).
  startTime?: string; // Retrieve workflows started after this (RFC 3339-compliant) timestamp.
  endTime?: string; // Retrieve workflows started before this (RFC 3339-compliant) timestamp.
  completedAfter?: string; // Retrieve workflows completed at or after this (RFC 3339-compliant) timestamp.
  completedBefore?: string; // Retrieve workflows completed at or before this (RFC 3339-compliant) timestamp.
  dequeuedAfter?: string; // Retrieve workflows dequeued at or after this (RFC 3339-compliant) timestamp.
  dequeuedBefore?: string; // Retrieve workflows dequeued at or before this (RFC 3339-compliant) timestamp.
  authenticatedUser?: string | string[]; // Retrieve workflows run by this authenticated user (or any of these users).
  applicationVersion?: string | string[]; // Retrieve workflows started on this application version (or any of these versions).
  executorId?: string | string[]; // Retrieve workflows run by this executor ID (or any of these executor IDs).
  workflow_id_prefix?: string | string[]; // Retrieve workflows whose ID have this prefix (or any of these prefixes).
  queueName?: string | string[]; // If this workflow is enqueued, on which queue (or any of these queues).
  queuesOnly?: boolean; // Return only workflows that are actively enqueued
  forkedFrom?: string | string[]; // Get workflows forked from this workflow ID (or any of these workflow IDs).
  wasForkedFrom?: boolean; // Filter workflows that have (or have not) been forked from.
  isFork?: boolean; // Filter workflows that are (or are not) themselves a fork. Opposite end of the relationship from wasForkedFrom.
  parentWorkflowID?: string | string[]; // Get workflows started by this parent workflow ID (or any of these parent workflow IDs).
  hasParent?: boolean; // Filter workflows that have (or do not have) a parent workflow.
  attributes?: Record<string, unknown>; // Retrieve workflows whose custom attributes contain all of these key-value pairs.
  scheduleName?: string | string[]; // Retrieve workflows enqueued by this named schedule (or any of these schedules).
  applicationName?: string | string[]; // Retrieve workflows owned by these applications, plus unclaimed ones. Unset retrieves this application's.
  shardKey?: string | string[]; // Retrieve workflows living under this shard key (or any of these keys). Requires a sharded system database.
  parentShardKey?: string | string[]; // Retrieve workflows whose parent lives under this shard key (or any of these keys). Requires a sharded system database.
  objectName?: string | string[]; // Retrieve workflows run on durable objects of this type (or any of these types).
  objectID?: string | string[]; // Retrieve workflows run on the durable object with this ID (or any of these IDs). Requires objectName.
  limit?: number; // Return up to this many workflows IDs. IDs are ordered by workflow creation time.
  offset?: number; // Skip this many workflows IDs. IDs are ordered by workflow creation time.
  sortDesc?: boolean; // Sort the workflows in descending order by creation time (default ascending order).
  loadInput?: boolean; // Load the input of the workflow (default true)
  loadOutput?: boolean; // Load the output of the workflow (default true)
}

export interface StepInfo {
  readonly functionID: number;
  readonly name: string;
  readonly output: unknown;
  readonly error: Error | null;
  readonly childWorkflowID: string | null;
  // The child workflow's shard key; undefined on an unsharded database
  readonly childShardKey?: string;
  readonly startedAtEpochMs?: number;
  readonly completedAtEpochMs?: number;
}

export interface ListWorkflowStepsOptions {
  limit?: number;
  offset?: number;
}

/** Enumeration of values for workflow status */
export const StatusString = {
  /** Workflow has may be running */
  PENDING: 'PENDING',
  /** Workflow complete with return value */
  SUCCESS: 'SUCCESS',
  /** Workflow complete with error thrown */
  ERROR: 'ERROR',
  /** Workflow has exceeded its maximum number of execution or recovery attempts */
  MAX_RECOVERY_ATTEMPTS_EXCEEDED: 'MAX_RECOVERY_ATTEMPTS_EXCEEDED',
  /** Workflow is being, or has been, cancelled */
  CANCELLED: 'CANCELLED',
  /** Workflow is on a `WorkflowQueue` and has not yet started */
  ENQUEUED: 'ENQUEUED',
  /** Workflow is on a `WorkflowQueue` waiting for a delay to expire before it can start */
  DELAYED: 'DELAYED',
  /** Workflow is parked in the database by a suspend-mode recv or sleep, until a send or its timer re-enqueues it */
  SUSPENDED: 'SUSPENDED',
} as const;

export type WorkflowStatusString =
  | 'PENDING'
  | 'SUCCESS'
  | 'ERROR'
  | 'MAX_RECOVERY_ATTEMPTS_EXCEEDED'
  | 'CANCELLED'
  | 'ENQUEUED'
  | 'DELAYED'
  | 'SUSPENDED';

export function isWorkflowActive(status: string) {
  return (
    status === StatusString.PENDING ||
    status === StatusString.ENQUEUED ||
    status === StatusString.DELAYED ||
    status === StatusString.SUSPENDED
  );
}

/**
 * Object representing an active or completed workflow execution, identified by the workflow UUID.
 * Allows retrieval of information about the workflow.
 */
export interface WorkflowHandle<R> {
  /**
   * Retrieve the workflow's status.
   * Statuses are updated asynchronously.
   */
  getStatus(): Promise<WorkflowStatus | null>;
  /**
   * Await workflow completion and return its result.
   */
  getResult(options?: WorkflowHandleGetResultOptions): Promise<R>;
  /**
   * Return the workflow's ID
   */
  get workflowID(): string;
  /** The shard key the workflow lives under; undefined on an unsharded database. */
  readonly shardKey?: string;
}

export interface InternalWFHandle<R> extends WorkflowHandle<R> {
  getResult(optionsOrFuncIdForGet?: WorkflowHandleGetResultOptions | number): Promise<R>;
}

/**
 * The handle returned when invoking a workflow with DBOSExecutor.workflow
 */
export class InvokedHandle<R> implements InternalWFHandle<R> {
  constructor(
    readonly workflowPromise: Promise<R>,
    readonly workflowID: string,
    readonly shardKey?: string,
  ) {}

  async getStatus(): Promise<WorkflowStatus | null> {
    return await DBOS.getWorkflowStatus(this.workflowID, { shardKey: this.shardKey });
  }

  async getResult(optionsOrFuncIdForGet?: WorkflowHandleGetResultOptions | number): Promise<R> {
    const funcIdForGet = typeof optionsOrFuncIdForGet === 'number' ? optionsOrFuncIdForGet : undefined;
    const pollingIntervalMs = resolvePollingIntervalMs(optionsOrFuncIdForGet);
    const suspended =
      typeof optionsOrFuncIdForGet === 'object' && optionsOrFuncIdForGet.suspend
        ? prepareResultSuspend('getResult')
        : undefined;
    if (suspended !== undefined) await suspended.ready;
    return await bindShardKeys([[this.workflowID, this.shardKey]], () =>
      runInternalStep(
        async () => {
          if (suspended !== undefined) await suspended.suspend.resultSuspend(DBOS.workflowID!, [this.workflowID]);
          try {
            return await this.workflowPromise;
          } catch (e) {
            if (!(e instanceof DBOSWorkflowSuspendedError && e.workflowID === this.workflowID)) throw e;
            // The workflow parked itself in the database: wait for the outcome a later execution records.
            return (await awaitRecordedResult<R>(this.workflowID, undefined, undefined, pollingIntervalMs)) as R;
          }
        },
        'DBOS.getResult',
        this.workflowID,
        suspended?.funcID ?? funcIdForGet,
      ),
    );
  }
}

/**
 * The handle returned when retrieving a workflow with DBOSExecutor.retrieve
 */
export class RetrievedHandle<R> implements InternalWFHandle<R> {
  constructor(
    readonly workflowID: string,
    readonly shardKey?: string,
  ) {}

  async getStatus(): Promise<WorkflowStatus | null> {
    return await DBOS.getWorkflowStatus(this.workflowID, { shardKey: this.shardKey });
  }

  async getResult(optionsOrFuncIdForGet?: WorkflowHandleGetResultOptions | number): Promise<R> {
    const funcIdForGet = typeof optionsOrFuncIdForGet === 'number' ? optionsOrFuncIdForGet : undefined;
    const pollingIntervalMs = resolvePollingIntervalMs(optionsOrFuncIdForGet);
    const suspended =
      typeof optionsOrFuncIdForGet === 'object' && optionsOrFuncIdForGet.suspend
        ? prepareResultSuspend('getResult')
        : undefined;
    if (suspended !== undefined) await suspended.ready;
    return (await bindShardKeys([[this.workflowID, this.shardKey]], () =>
      getResultInternal<R>(
        this.workflowID,
        undefined,
        undefined,
        suspended?.funcID ?? funcIdForGet,
        pollingIntervalMs,
        suspended?.suspend,
      ),
    )) as Promise<R>;
  }
}

registerSerializationRecipe<WorkflowHandle<unknown>, { wfid: string; shardKey?: string }>({
  name: 'DBOS.WorkflowHandle',
  isApplicable: (v: unknown): v is WorkflowHandle<unknown> => {
    return v instanceof RetrievedHandle || v instanceof InvokedHandle;
  },
  serialize: (v: WorkflowHandle<unknown>) => {
    return v.shardKey === undefined ? { wfid: v.workflowID } : { wfid: v.workflowID, shardKey: v.shardKey };
  },
  deserialize: (s: { wfid: string; shardKey?: string }) => new RetrievedHandle(s.wfid, s.shardKey),
});
