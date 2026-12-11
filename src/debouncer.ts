import { DBOS, DBOSClient } from '.';
import { runTransactionalInternalStep, StartWorkflowParams } from './dbos';
import { DBOSExecutor } from './dbos-executor';
import { getNextWFID } from './context';
import {
  ConfiguredInstance,
  ensureDBOSIsLaunched,
  getFunctionRegistration,
  getFunctionRegistrationByName,
  getRegisteredFunctionClassName,
  UntypedAsyncFunction,
} from './decorators';
import { DurableObject, objectSerialization } from './durable_object';
import { isPartitionedQueue, type WorkflowQueue } from './wfqueue';
import { DBOSError, DBOSQueueDuplicatedError, getDBOSErrorCode, QueueDedupIDDuplicated } from './error';
import { validateObjectOptions } from './enqueue_options';
import { serializeArgs, serializeFunctionInputOutput } from './serialization';
import { DebounceResult, InternalEnqueueOptions } from './system_database';
import { INTERNAL_QUEUE_NAME } from './utils';
import { WorkflowHandle, WorkflowSerializationFormat } from './workflow';
import { PortableWorkflowError } from '../schemas/system_db_schema';

// Parameters for the debouncer
interface DebouncerParams {
  workflowName: string;
  workflowClassName: string;
  startWorkflowParams?: StartWorkflowParams;
  debounceTimeoutMs?: number;
  // The application the debounce acts for; undefined means the caller's own.
  applicationName?: string;
}

// Where a debounced workflow runs; debounces coalesce only when all of it matches.
interface DebounceIdentity {
  queuePartitionKey?: string;
  workflowConfigName?: string;
  objectName?: string;
  objectID?: string;
}

/**
 * The deduplication ID a debounce holds. Plain: `${className}.${workflowName}-${key}`. With an identity, the key is
 * replaced by JSON.stringify([partitionKey, configName, objectName, objectID, key]); className is the row's.
 */
export function debounceDeduplicationID(
  className: string,
  workflowName: string,
  debounceKey: string,
  identity: DebounceIdentity,
): string {
  const fields = [
    identity.queuePartitionKey ?? null,
    identity.workflowConfigName || null,
    identity.objectName ?? null,
    identity.objectID ?? null,
  ];
  const prefix = `${className}.${workflowName}-`;
  return fields.every((f) => f === null)
    ? `${prefix}${debounceKey}`
    : `${prefix}${JSON.stringify([...fields, debounceKey])}`;
}

/** The property holding `workflow` on `target` or its prototype chain, so the debounce can start it there. */
function methodKey(target: object, workflow: UntypedAsyncFunction): string | symbol | undefined {
  for (let o: object | null = target; o && o !== Object.prototype; o = Object.getPrototypeOf(o) as object | null) {
    for (const key of Reflect.ownKeys(o)) {
      if (Object.getOwnPropertyDescriptor(o, key)?.value === workflow) return key;
    }
  }
  return undefined;
}

interface DebouncerConfig<Args extends unknown[], Return> {
  workflow: (...args: Args) => Promise<Return>;
  /** The durable object ref or configured instance the workflow method runs on. */
  target?: DurableObject | ConfiguredInstance;
  startWorkflowParams?: StartWorkflowParams;
  debounceTimeoutMs?: number;
  /** The application this debounce acts for. Defaults to the caller's own. */
  applicationName?: string;
}

interface DebouncerClientConfig {
  workflowName: string;
  workflowClassName?: string;
  /** The configured instance the workflow method runs on. */
  workflowConfigName?: string;
  /** The durable object the workflow method runs on; given together, never with a class or instance. */
  objectName?: string;
  objectID?: string;
  startWorkflowParams?: StartWorkflowParams;
  debounceTimeoutMs?: number;
  // Serialization format for the workflow's inputs, e.g. 'portable' for a workflow registered with portable serialization.
  serializationType?: WorkflowSerializationFormat;
  /** The application this debounce acts for. Defaults to the client's own. */
  applicationName?: string;
}

/**
 * True if `e` is a queue-deduplication error, including the portable-serialization
 * replay form, which carries only the original type name.
 */
function isQueueDeduplicatedError(e: unknown): boolean {
  if (e instanceof Error && getDBOSErrorCode(e) === QueueDedupIDDuplicated) {
    return true;
  }
  return e instanceof PortableWorkflowError && e.name === DBOSQueueDuplicatedError.name;
}

/**
 * A debounce owns the workflow's deduplication ID (the debounce key) and its delay
 * (the debounce period), so a caller must not also set them. Priority is rejected
 * because it cannot apply to a debounced enqueue. A server-side debounce also
 * rejects a caller-set applicationName; the client accepts it as a fallback.
 */
function rejectConflictingOptions(params: StartWorkflowParams | undefined, rejectApplicationName = false): void {
  const enqueueOptions = params?.enqueueOptions;
  if (rejectApplicationName && enqueueOptions?.applicationName !== undefined) {
    throw new DBOSError(
      "Cannot debounce a workflow with an applicationName set: the debouncer's own applicationName option names the target application.",
    );
  }
  if (enqueueOptions?.deduplicationID !== undefined) {
    throw new DBOSError(
      'Cannot debounce a workflow with a deduplicationID set: the debounce key is used as the workflow deduplication ID.',
    );
  }
  if (enqueueOptions?.delaySeconds !== undefined) {
    throw new DBOSError('Cannot debounce a workflow with a delay set: the debounce period controls the delay.');
  }
  if (enqueueOptions?.priority !== undefined) {
    throw new DBOSError(
      'Cannot debounce a workflow with a priority set: priority is not supported for debounced workflows.',
    );
  }
  if (params?.duplicationPolicy === 'return-existing') {
    throw new DBOSError(
      "Cannot debounce a workflow with duplicationPolicy 'return-existing': a debounce owns the deduplication behavior.",
    );
  }
  if (params?.workflowIDReusePolicy === 'reject') {
    throw new DBOSError(
      "Cannot debounce a workflow with workflowIDReusePolicy 'reject': a debounce owns how its workflow is started.",
    );
  }
}

// The action a debounce caller should take after a bounce attempt.
type BounceAction = 'return' | 'enqueue' | 'raise' | 'retry';

/** Refuse a partitioned queue with no partition key: its runs would never dequeue. */
function refusePartitionedQueueWithoutKey(queue: WorkflowQueue | null, identity: DebounceIdentity): void {
  if (queue && identity.queuePartitionKey === undefined && isPartitionedQueue(queue)) {
    throw new DBOSError(
      `Queue '${queue.name}' is partitioned, so a debounced workflow on it needs a queuePartitionKey`,
    );
  }
}

/**
 * Decide what a debounce caller should do after a bounce attempt.
 * - 'return': an existing debounced workflow was extended; return a handle to it.
 * - 'enqueue': the key is unheld; enqueue a fresh debounced workflow.
 * - 'raise': the key is held by a non-debounced workflow, by a different workflow (or another
 *   partition, instance or object) whose debounce key collides, or by an application other than the
 *   target; surface the conflict.
 * - 'retry': a same-name debounced holder flipped out of DELAYED mid-bounce (a rare race); retry.
 */
function classifyBounce(
  result: DebounceResult,
  workflowName: string,
  workflowClassName: string,
  targetApplicationName?: string,
): BounceAction {
  if (result.bouncedWorkflowID !== null) {
    return 'return';
  }
  if (result.holderWorkflowID === null) {
    return 'enqueue';
  }
  if (!result.holderIsDebounced) {
    return 'raise';
  }
  if (result.holderWorkflowName !== workflowName || (result.holderWorkflowClassName ?? '') !== workflowClassName) {
    return 'raise';
  }
  if (result.holderIdentityMatches === false) {
    return 'raise';
  }
  // A foreign holder never leaves DELAYED on the target's account, so retrying would spin.
  // Missing on a checkpoint recorded before holders carried an owner, which reads as unclaimed.
  const holderApplicationName = result.holderApplicationName ?? null;
  if (
    targetApplicationName !== undefined &&
    holderApplicationName !== null &&
    holderApplicationName !== targetApplicationName
  ) {
    return 'raise';
  }
  return 'retry';
}

export class Debouncer<Args extends unknown[], Return> {
  private readonly cfg: DebouncerParams;
  private readonly target: DurableObject | ConfiguredInstance | undefined;
  private readonly targetKey: string | symbol | undefined;
  constructor(params: DebouncerConfig<Args, Return>) {
    const wInfo = getFunctionRegistration(params.workflow);
    this.cfg = {
      workflowName: wInfo?.name ?? params.workflow.name,
      workflowClassName: getRegisteredFunctionClassName(params.workflow),
      startWorkflowParams: params.startWorkflowParams,
      debounceTimeoutMs: params.debounceTimeoutMs,
      applicationName: params.applicationName,
    };
    this.target = params.target;
    if (this.target !== undefined) {
      if (!(this.target instanceof DurableObject) && !(this.target instanceof ConfiguredInstance)) {
        throw new DBOSError('A debouncer target must be a durable object ref or a ConfiguredInstance');
      }
      this.targetKey = methodKey(this.target, params.workflow as UntypedAsyncFunction);
      if (this.targetKey === undefined) {
        throw new DBOSError(`Cannot debounce "${this.cfg.workflowName}": it is not a method of the debouncer's target`);
      }
    } else if (wInfo?.isInstance) {
      throw new DBOSError(
        `Cannot debounce instance method "${this.cfg.workflowName}" without a target: pass the object or instance to run it on as \`target\``,
      );
    }
  }

  /** Where the debounced workflow runs, and the class name its row stores. */
  private identity(): { identity: DebounceIdentity; rowClassName: string } {
    const identity: DebounceIdentity = {
      queuePartitionKey: this.cfg.startWorkflowParams?.enqueueOptions?.queuePartitionKey,
    };
    if (this.target instanceof DurableObject) {
      // Object rows store no class name; the object identifies the type.
      return {
        identity: { ...identity, objectName: this.target.objectName, objectID: this.target.objectID },
        rowClassName: '',
      };
    }
    if (this.target instanceof ConfiguredInstance) {
      identity.workflowConfigName = this.target.name;
    }
    return { identity, rowClassName: this.cfg.workflowClassName };
  }

  async debounce(debounceKey: string, debouncePeriodMs: number, ...args: Args): Promise<WorkflowHandle<Return>> {
    if (debouncePeriodMs <= 0) {
      throw Error(`debouncePeriodMs must be positive, not ${debouncePeriodMs}`);
    }
    ensureDBOSIsLaunched('debounce');
    rejectConflictingOptions(this.cfg.startWorkflowParams, true);

    const exec = DBOSExecutor.globalInstance!;
    const queueName = this.cfg.startWorkflowParams?.queueName ?? INTERNAL_QUEUE_NAME;
    const { identity, rowClassName } = this.identity();
    const deduplicationID = debounceDeduplicationID(rowClassName, this.cfg.workflowName, debounceKey, identity);

    // Capture a pinned workflow ID once: it is re-applied on every enqueue attempt (a lost
    // dedup race consumes it before throwing) and goes unused when a bounce coalesces.
    const pinnedWorkflowID = getNextWFID(this.cfg.startWorkflowParams?.workflowID);

    // Resolve the workflow function so bounced inputs serialize identically to enqueued ones.
    const methReg = getFunctionRegistrationByName(this.cfg.workflowClassName, this.cfg.workflowName);
    if (!methReg || !methReg.registeredFunction) {
      throw new DBOSError(`Invalid workflow name provided to debouncer: ${this.cfg.workflowName}`);
    }
    const func = methReg.registeredFunction as UntypedAsyncFunction;
    const serializationType =
      methReg.workflowConfig?.serialization ??
      (this.target instanceof DurableObject ? objectSerialization(this.target.constructor) : undefined);
    // One owner for the whole operation: the bounce scope, the conflict check, and the fresh enqueue must agree.
    const targetApp = this.cfg.applicationName ?? exec.systemDatabase.appName;

    while (true) {
      // Try to extend an existing debounced workflow for this key first (the sole coalescing mechanism).
      // In a workflow, the bounce commits atomically with its step checkpoint so a crash can never
      // commit one without the other, which on recovery would re-bounce work that already ran.
      const funcArgs = await serializeFunctionInputOutput(
        serializationType === 'portable' ? { positionalArgs: args } : args,
        [this.cfg.workflowName, '<arguments>'],
        exec.serializer,
        serializationType,
      );
      const bounceParams = {
        workflowName: this.cfg.workflowName,
        workflowClassName: rowClassName,
        queueName,
        deduplicationID,
        delayUntilEpochMS: Date.now() + debouncePeriodMs,
        input: funcArgs.stringified,
        serialization: funcArgs.sername,
        applicationName: targetApp,
        ...identity,
      };
      // The queue check reads the database, so it runs inside the bounce's recorded step.
      const result = await runTransactionalInternalStep<DebounceResult>(async (client) => {
        const record = await exec.systemDatabase.getQueue(queueName, client);
        if (record?.partitionQueue && identity.queuePartitionKey === undefined) {
          throw new DBOSError(
            `Queue '${queueName}' is partitioned, so a debounced workflow on it needs a queuePartitionKey`,
          );
        }
        return exec.systemDatabase.debounceDelayedWorkflow(bounceParams, client);
      }, 'DBOS.debounceDelayedWorkflow');

      const action = classifyBounce(result, this.cfg.workflowName, rowClassName, targetApp);
      if (action === 'return') {
        return DBOS.retrieveWorkflow<Return>(result.bouncedWorkflowID!);
      }
      if (action === 'raise') {
        throw new DBOSQueueDuplicatedError(pinnedWorkflowID ?? '', queueName, deduplicationID);
      }
      if (action === 'retry') {
        continue;
      }

      // action === 'enqueue': the key is free, create a fresh debounced workflow.
      const debounceDeadlineEpochMS = this.cfg.debounceTimeoutMs ? Date.now() + this.cfg.debounceTimeoutMs : undefined;
      try {
        const enqueueOptions: InternalEnqueueOptions = {
          applicationVersion: this.cfg.startWorkflowParams?.enqueueOptions?.applicationVersion,
          deduplicationID,
          delaySeconds: debouncePeriodMs / 1000,
          debounceDeadlineEpochMS,
          isDebounced: true,
          applicationName: this.cfg.applicationName,
          queuePartitionKey: identity.queuePartitionKey,
        };
        // A null timeout detaches any propagated workflow deadline: a debounce delay can be long,
        // so an inherited absolute deadline could expire before the debounced workflow ever runs.
        const startParams: StartWorkflowParams = {
          workflowID: pinnedWorkflowID,
          queueName,
          timeoutMS: this.cfg.startWorkflowParams?.timeoutMS ?? null,
          workflowAttributes: this.cfg.startWorkflowParams?.workflowAttributes,
          authenticatedUser: this.cfg.startWorkflowParams?.authenticatedUser,
          authenticatedRoles: this.cfg.startWorkflowParams?.authenticatedRoles,
          enqueueOptions,
        };
        // A method starts on its target, which runs as `this` and is never stored in the inputs.
        const handle =
          this.target !== undefined
            ? await (
                DBOS.startWorkflow(this.target, startParams) as unknown as Record<
                  string | symbol,
                  (...a: unknown[]) => Promise<WorkflowHandle<unknown>>
                >
              )[this.targetKey!](...args)
            : await DBOS.startWorkflow(func, startParams)(...args);
        return handle as WorkflowHandle<Return>;
      } catch (e) {
        // A concurrent debounce grabbed the key between bounce and enqueue; loop to bounce that workflow instead.
        if (!isQueueDeduplicatedError(e)) {
          throw e;
        }
        continue;
      }
    }
  }
}

export class DebouncerClient {
  private readonly cfg: DebouncerParams;
  private readonly serializationType: WorkflowSerializationFormat;
  private readonly identity: DebounceIdentity;
  constructor(
    readonly client: DBOSClient,
    params: DebouncerClientConfig,
  ) {
    this.cfg = {
      workflowName: params.workflowName,
      workflowClassName: params.workflowClassName || '',
      startWorkflowParams: params.startWorkflowParams,
      debounceTimeoutMs: params.debounceTimeoutMs,
      applicationName: params.applicationName,
    };
    this.serializationType = params.serializationType;
    validateObjectOptions(params);
    this.identity = {
      queuePartitionKey: params.startWorkflowParams?.enqueueOptions?.queuePartitionKey,
      workflowConfigName: params.workflowConfigName || undefined,
      objectName: params.objectName,
      objectID: params.objectID,
    };
  }

  async debounce(debounceKey: string, debouncePeriodMs: number, ...args: unknown[]): Promise<WorkflowHandle<unknown>> {
    if (debouncePeriodMs <= 0) {
      throw Error(`debouncePeriodMs must be positive, not ${debouncePeriodMs}`);
    }
    rejectConflictingOptions(this.cfg.startWorkflowParams);

    const queueName = this.cfg.startWorkflowParams?.queueName ?? INTERNAL_QUEUE_NAME;
    // A queue this database does not know is left to the enqueue.
    refusePartitionedQueueWithoutKey(await this.client.retrieveQueue(queueName), this.identity);
    const deduplicationID = debounceDeduplicationID(
      this.cfg.workflowClassName,
      this.cfg.workflowName,
      debounceKey,
      this.identity,
    );
    // One owner for the whole operation: the debouncer's target wins, then the workflow options', then the client's.
    const targetApp =
      this.cfg.applicationName ??
      this.cfg.startWorkflowParams?.enqueueOptions?.applicationName ??
      this.client.applicationName;

    while (true) {
      // Try to extend an existing debounced workflow for this key first (the sole coalescing mechanism).
      const serparam = await serializeArgs(args, undefined, this.client.serializer, this.serializationType);
      const result = await this.client.debounceDelayedWorkflow({
        workflowName: this.cfg.workflowName,
        workflowClassName: this.cfg.workflowClassName,
        queueName,
        deduplicationID,
        delayUntilEpochMS: Date.now() + debouncePeriodMs,
        input: serparam.serializedValue,
        serialization: serparam.serialization,
        applicationName: targetApp,
        ...this.identity,
      });

      const action = classifyBounce(result, this.cfg.workflowName, this.cfg.workflowClassName, targetApp);
      if (action === 'return') {
        return this.client.retrieveWorkflow(result.bouncedWorkflowID!);
      }
      if (action === 'raise') {
        throw new DBOSQueueDuplicatedError(this.cfg.startWorkflowParams?.workflowID ?? '', queueName, deduplicationID);
      }
      if (action === 'retry') {
        continue;
      }

      // action === 'enqueue': the key is free, create a fresh debounced workflow.
      const debounceDeadlineEpochMS = this.cfg.debounceTimeoutMs ? Date.now() + this.cfg.debounceTimeoutMs : undefined;
      try {
        const workflowID = await this.client.enqueueDebounced(
          {
            workflowName: this.cfg.workflowName,
            workflowClassName: this.cfg.workflowClassName || undefined,
            workflowConfigName: this.identity.workflowConfigName,
            objectName: this.identity.objectName,
            objectID: this.identity.objectID,
            queuePartitionKey: this.identity.queuePartitionKey,
            queueName,
            workflowID: this.cfg.startWorkflowParams?.workflowID,
            workflowTimeoutMS: this.cfg.startWorkflowParams?.timeoutMS ?? undefined,
            appVersion: this.cfg.startWorkflowParams?.enqueueOptions?.applicationVersion,
            attributes: this.cfg.startWorkflowParams?.workflowAttributes,
            authenticatedUser: this.cfg.startWorkflowParams?.authenticatedUser,
            authenticatedRoles: this.cfg.startWorkflowParams?.authenticatedRoles,
            deduplicationID,
            delaySeconds: debouncePeriodMs / 1000,
            serializationType: this.serializationType,
            applicationName: targetApp,
          },
          debounceDeadlineEpochMS,
          args,
        );
        return this.client.retrieveWorkflow(workflowID);
      } catch (e) {
        // A concurrent debounce grabbed the key between bounce and enqueue; loop to bounce that workflow instead.
        if (!isQueueDeduplicatedError(e)) {
          throw e;
        }
        continue;
      }
    }
  }
}
