/**
 * Status-row construction for enqueueing a workflow from options alone, backing `DBOS.enqueueWorkflowWithOptions`.
 * It builds the same ENQUEUED row a `DBOSClient.enqueue` would, indistinguishable to the executor that runs it.
 */

import { randomUUID } from 'node:crypto';
import type { DuplicationPolicy, SystemDatabase, WorkflowStatusInternal } from './system_database';
import {
  StatusString,
  validateWorkflowAttributes,
  type WorkflowIDReusePolicy,
  type WorkflowSerializationFormat,
} from './workflow';
import { type DBOSSerializer, serializeArgs } from './serialization';
import {
  DBOSError,
  DBOSInvalidQueuePriorityError,
  DBOSInvalidWorkflowTransitionError,
  DBOSQueueDuplicatedError,
} from './error';
import { DBOS_QUEUE_MIN_PRIORITY, DBOS_QUEUE_MAX_PRIORITY } from './dbos-executor';
import { validateShardKey } from './shard_keys';

/**
 * Options describing a workflow to enqueue by name, without a reference to its
 * function. The workflow may be implemented by another process, or in another
 * language, as long as it shares this system database.
 */
export interface EnqueueWorkflowOptions {
  /** The name of the queue to which the workflow will be enqueued. */
  queueName: string;
  /** The name of the method that will be invoked when the workflow runs. */
  workflowName: string;
  /** The class containing the method to invoke, if any. */
  workflowClassName?: string;
  /** The ConfiguredInstance containing the method to invoke, if any. */
  workflowConfigName?: string;
  /** The durable object type whose method to invoke; given with `objectID`, never with `workflowClassName` or `workflowConfigName`. */
  objectName?: string;
  /** The ID of the durable object to run the method on; given with `objectName`. */
  objectID?: string;
  /** An identifier for the workflow, for idempotency. A new UUID if unset. */
  workflowID?: string;
  /** How to handle a `workflowID` already in use, whatever its status. Defaults to `'return-existing'`; match a rejection with `isWorkflowIDInUseError`. */
  workflowIDReusePolicy?: WorkflowIDReusePolicy;
  /**
   * The application version this workflow requires. If unset, only an executor
   * running the latest registered application version dequeues it.
   */
  appVersion?: string;
  /** Timeout in milliseconds, measured from the moment the workflow is dequeued. */
  workflowTimeoutMS?: number;
  /** Deduplication ID, unique across the whole queue including all partitions; no deduplication is performed if unset. */
  deduplicationID?: string;
  /** Serialization for the enqueued arguments. */
  serializationType?: WorkflowSerializationFormat;
  /** Priority on the queue, 0 ~ 2,147,483,647. Default 0 (highest priority). */
  priority?: number;
  /** Partition key for partitioned queues. */
  queuePartitionKey?: string;
  /** Seconds to delay before the workflow becomes eligible to run. */
  delaySeconds?: number;
  /** Custom key-value attributes to attach to the workflow at creation. */
  attributes?: Record<string, unknown>;
  /** The authenticated user recorded on the workflow. Defaults to the caller's ambient authenticated user, if any. */
  authenticatedUser?: string;
  /** The authenticated roles recorded on the workflow. Defaults to the caller's ambient authenticated roles, if any. */
  authenticatedRoles?: string[];
  /**
   * The application that owns and runs this workflow. Defaults to the enqueuer's own
   * application. Leaving both unset enqueues an unclaimed workflow, which any
   * application sharing the system database may run.
   */
  applicationName?: string;
  /** The shard key the workflow lives under; required on a sharded system database. */
  shardKey?: string;
}

/**
 * Build (without persisting) the ENQUEUED row these options describe. Fields DBOS internals
 * own (parent linkage, executor, application ID) are left unset here and stamped by the caller.
 */
export async function buildEnqueueStatus(
  options: EnqueueWorkflowOptions,
  serializer: DBOSSerializer,
  positionalArgs: unknown[],
  namedArgs?: Record<string, unknown>,
  defaultSerialization?: WorkflowSerializationFormat,
): Promise<WorkflowStatusInternal> {
  validateWorkflowAttributes(options.attributes);
  if (
    options.priority !== undefined &&
    (options.priority < DBOS_QUEUE_MIN_PRIORITY || options.priority > DBOS_QUEUE_MAX_PRIORITY)
  ) {
    throw new DBOSInvalidQueuePriorityError(options.priority, DBOS_QUEUE_MIN_PRIORITY, DBOS_QUEUE_MAX_PRIORITY);
  }
  if (options.workflowID !== undefined && options.workflowID.trim() === '') {
    throw new DBOSError(
      `Invalid workflow ID '${options.workflowID}': workflow IDs must be non-empty and cannot be only whitespace.`,
    );
  }
  validateShardKey(options.shardKey);
  validateObjectOptions(options);
  const workflowUUID = options.workflowID ?? randomUUID();
  const serparam = await serializeArgs(
    positionalArgs,
    namedArgs,
    serializer,
    options.serializationType ?? defaultSerialization,
  );
  const delayUntilEpochMS =
    options.delaySeconds !== undefined && options.delaySeconds > 0
      ? Math.round(Date.now() + options.delaySeconds * 1000)
      : undefined;

  return {
    workflowUUID,
    status: delayUntilEpochMS !== undefined ? StatusString.DELAYED : StatusString.ENQUEUED,
    workflowName: options.workflowName,
    workflowClassName: options.workflowClassName ?? '',
    workflowConfigName: options.workflowConfigName ?? '',
    queueName: options.queueName,
    authenticatedUser: options.authenticatedUser ?? '',
    output: null,
    error: null,
    assumedRole: '',
    authenticatedRoles: options.authenticatedRoles ?? [],
    executorId: '',
    applicationVersion: options.appVersion,
    applicationID: '',
    timeoutMS: options.workflowTimeoutMS,
    deadlineEpochMS: undefined,
    input: serparam.serializedValue,
    deduplicationID: options.deduplicationID,
    priority: options.priority ?? 0,
    queuePartitionKey: options.queuePartitionKey,
    serialization: serparam.serialization,
    delayUntilEpochMS,
    attributes: options.attributes,
    applicationName: options.applicationName,
    shardKey: options.shardKey,
    objectName: options.objectName,
    objectID: options.objectID,
  };
}

/** Require a durable object's name and ID together, non-empty, and never with a class or configured instance. */
export function validateObjectOptions(options: {
  objectName?: string;
  objectID?: string;
  workflowClassName?: string;
  workflowConfigName?: string;
}): void {
  const { objectName, objectID } = options;
  if (objectName === undefined && objectID === undefined) return;
  if (objectName === undefined || objectID === undefined) {
    throw new DBOSError('objectName and objectID must be given together');
  }
  if (objectName === '' || objectID === '') {
    throw new DBOSError('objectName and objectID cannot be empty');
  }
  if (options.workflowClassName || options.workflowConfigName) {
    throw new DBOSError('objectName and objectID cannot be combined with workflowClassName or workflowConfigName');
  }
}

export async function insertEnqueueStatus(
  sysdb: SystemDatabase,
  status: WorkflowStatusInternal,
  options: { workflowIDReusePolicy?: WorkflowIDReusePolicy; duplicationPolicy?: DuplicationPolicy },
  creatorXid: string,
): Promise<string> {
  const returnExisting = options.duplicationPolicy === 'return-existing';
  if (returnExisting && !status.deduplicationID) {
    throw new DBOSInvalidWorkflowTransitionError("`duplicationPolicy: 'return-existing'` requires `deduplicationID`");
  }
  while (true) {
    try {
      await sysdb.initWorkflowStatus(status, creatorXid, undefined, options.workflowIDReusePolicy);
      return status.workflowUUID;
    } catch (e) {
      if (!returnExisting || !(e instanceof DBOSQueueDuplicatedError)) throw e;
      const existingID = await sysdb.getDeduplicatedWorkflow(status.queueName!, status.deduplicationID!);
      if (existingID) return existingID;
      // The holder released the deduplication ID between the insert and the lookup: try to claim it.
    }
  }
}
