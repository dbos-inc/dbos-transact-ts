import { DBOSContextualLogger } from './telemetry/logs';
import { AsyncLocalStorage } from 'async_hooks';
import { DBOSError, DBOSInvalidWorkflowTransitionError } from './error';
import { DBOSExecutor } from './dbos-executor';
import { WorkflowSerializationFormat } from './workflow';
import type { DataSourceTransactionHandler } from './datasource';

export interface StepStatus {
  stepID: number;
  currentAttempt?: number;
  maxAttempts?: number;
  /**
   * If the step is configured with `timeoutMS`: fires when the current attempt's timeout expires,
   * so the step can cancel its underlying operation. A fresh signal is issued for each retry attempt.
   */
  timeoutSignal?: AbortSignal;
  /**
   * Fires when the step's workflow is cancelled, so the step can cancel its underlying operation.
   * Cancellation is detected by polling, so the signal fires within about a second of the cancel.
   * All attempts of the step share one signal; if it fires and the workflow is then resumed, later attempts get a fresh one.
   */
  readonly cancelSignal: AbortSignal;
}

export interface DBOSContextOptions {
  idAssignedForNextWorkflow?: string;
  queueAssignedForWorkflows?: string;
  logger?: DBOSContextualLogger;
  authenticatedUser?: string;
  authenticatedRoles?: string[];
  assumedRole?: string;
  workflowTimeoutMS?: number | null;
  serializationType?: WorkflowSerializationFormat;
  // Shard key for the workflows started from this context, set by DBOS.withShardKey.
  shardKeyForNextWorkflow?: string;
}

export interface DBOSLocalCtx extends DBOSContextOptions {
  workflowId?: string;
  shardKey?: string; // Shard key of the running workflow; undefined on an unsharded database
  curWFFunctionId?: number; // If currently in a WF, the current call number / ID
  activeStreamReads?: number; // Checkpointed stream reads that have reserved a step but not yet recorded it
  deadlineEpochMS?: number;
  curStepFunctionId?: number; // If currently in a step, its function ID
  stepStatus?: StepStatus; // If currently in a step, its public status object
  curTxFunctionId?: number; // If currently in a tx, its function ID
  inNestedTx?: boolean; // If the current tx was started inside another tx, which may hold the connection it waits for
  ownerXid?: string; // Token this execution wrote to the row's owner_xid; checkpoints land only while it still matches
  usedDataSources?: Set<DataSourceTransactionHandler>; // Data sources this workflow called; its checkpoints go when it completes
}

/** The ownership token of the execution writing for `workflowID`, or undefined when there is nothing to check. */
export function currentOwnerXid(workflowID: string): string | undefined {
  const ctx = getCurrentContextStore();
  if (ctx === undefined || ctx.workflowId !== workflowID) return undefined;
  // Every execution path sets a token before its workflow runs; a context without one is a bug.
  if (ctx.ownerXid === undefined) {
    throw new DBOSError(`Workflow ${workflowID} is writing without an ownership token`);
  }
  return ctx.ownerXid;
}

/** The ownership token of the execution writing a step for `workflowID`; throws outside that workflow's execution. */
export function requireOwnerXid(workflowID: string): string {
  const ownerXid = currentOwnerXid(workflowID);
  if (ownerXid === undefined) {
    throw new DBOSError(`Workflow ${workflowID} is writing a step outside its own execution`);
  }
  return ownerXid;
}

/** A child's default ID: its parent's plus the call number, and the parent's key when the child's differs. */
export function childWorkflowID(
  parentID: string,
  functionID: number,
  parentKey: string | undefined,
  childKey: string | undefined,
): string {
  const base = `${parentID}-${functionID}`;
  if (parentKey === undefined || childKey === undefined || childKey === parentKey) {
    return base;
  }
  return `${[...parentKey].length}:${parentKey}:${base}`;
}

/** The idempotency key a send derives from its step: the sender's ID, with its shard key when it has one. */
export function sendIdempotencyKey(workflowID: string, shardKey: string | undefined, functionID: number): string {
  const sender = shardKey === undefined ? workflowID : `${[...shardKey].length}:${shardKey}:${workflowID}`;
  return `${sender}::${functionID}::0`;
}

/** The shard key the next workflow started from this context runs under, as set by DBOS.withShardKey. */
export function nextWorkflowShardKey(ctx: DBOSLocalCtx | undefined): string | undefined {
  return ctx?.shardKeyForNextWorkflow;
}

export function isWithinWorkflowCtx(ctx: DBOSLocalCtx) {
  if (ctx.workflowId === undefined) return false;
  return true;
}

function isInStepCtx(ctx: DBOSLocalCtx) {
  if (ctx.workflowId === undefined) return false;
  // A function ID of 0 is a step like any other, so test for absence rather than truthiness.
  if (ctx.curStepFunctionId !== undefined) return true;
  return false;
}

function isInTxnCtx(ctx: DBOSLocalCtx) {
  if (ctx.workflowId === undefined) return false;
  if (ctx.curTxFunctionId !== undefined) return true;
  return false;
}

export function isInWorkflowCtx(ctx: DBOSLocalCtx) {
  if (!isWithinWorkflowCtx(ctx)) return false;
  if (isInStepCtx(ctx)) return false;
  if (isInTxnCtx(ctx)) return false;
  return true;
}

const asyncLocalCtx = new AsyncLocalStorage<DBOSLocalCtx>();

export function getCurrentContextStore(): DBOSLocalCtx | undefined {
  return asyncLocalCtx.getStore();
}

// Stop signal of the background DBOS loop (scheduler, queue runner) whose system database retries may be abandoned.
const dbRetryAbortCtx = new AsyncLocalStorage<AbortSignal | undefined>();

/** Run a background loop so its system database retries give up once `signal` aborts. Must never run user code. */
export function runWithAbortableDbRetries<R>(signal: AbortSignal, callback: () => Promise<R>): Promise<R> {
  return dbRetryAbortCtx.run(signal, callback);
}

/** Leave an abortable-retry scope, e.g. to launch a workflow from a background loop. */
export function runWithoutAbortableDbRetries<R>(callback: () => Promise<R>): Promise<R> {
  return dbRetryAbortCtx.run(undefined, callback);
}

/** The signal that may cut short the current system database retry, if any. */
export function currentDbRetryAbortSignal(): AbortSignal | undefined {
  const signal = dbRetryAbortCtx.getStore();
  if (!signal) return undefined;
  // Never inside a workflow: an abandoned retry's error would be recorded as the workflow's outcome.
  const ctx = asyncLocalCtx.getStore();
  if (ctx && isWithinWorkflowCtx(ctx)) return undefined;
  return signal;
}

export function getNextWFID(assignedID?: string) {
  let wfId = assignedID;
  if (!wfId) {
    const pctx = getCurrentContextStore();
    const nextID = pctx?.idAssignedForNextWorkflow;
    if (nextID) {
      wfId = nextID;
      pctx.idAssignedForNextWorkflow = undefined;
    }
  }
  return wfId;
}

// Take the next call ID, and reserve `extraIDs` more right after it for the same call.
export function functionIDGetIncrement(extraIDs: number = 0): number {
  const pctx = getCurrentContextStore();
  if (!pctx) throw new DBOSInvalidWorkflowTransitionError(`Attempt to get a call ID number outside of a workflow`);
  return functionIDGetIncrementForCtx(pctx, extraIDs);
}

// Take the next call ID from a context held across awaits, where the ambient one may have moved on.
export function functionIDGetIncrementForCtx(pctx: DBOSLocalCtx, extraIDs: number = 0): number {
  if (!isInWorkflowCtx(pctx))
    throw new DBOSInvalidWorkflowTransitionError(
      `Attempt to get a call ID number in a workflow that is already in a call`,
    );
  if (pctx.curWFFunctionId === undefined) pctx.curWFFunctionId = 0;
  const id = pctx.curWFFunctionId;
  pctx.curWFFunctionId += 1 + extraIDs;
  return id;
}

export function functionIDGet(): number {
  const pctx = getCurrentContextStore();
  if (!pctx) throw new DBOSInvalidWorkflowTransitionError(`Attempt to get a call ID number outside of a workflow`);
  if (!isInWorkflowCtx(pctx))
    throw new DBOSInvalidWorkflowTransitionError(
      `Attempt to get a call ID number in a workflow that is already in a call`,
    );
  if (pctx.curWFFunctionId === undefined) pctx.curWFFunctionId = 0;
  return pctx.curWFFunctionId;
}

export async function runWithTopContext<R>(ctx: DBOSLocalCtx, callback: () => Promise<R>): Promise<R> {
  return await asyncLocalCtx.run(ctx, callback);
}

export async function runWithParentContext<R>(
  pctx: DBOSLocalCtx | undefined,
  ctx: DBOSLocalCtx,
  callback: () => Promise<R>,
): Promise<R> {
  return await asyncLocalCtx.run(
    {
      ...pctx,
      ...ctx,
    },
    callback,
  );
}

export async function runWithDataSourceContext<R>(callnum: number, callback: () => Promise<R>) {
  // Check we are in a workflow context and not in a step / transaction already
  const pctx = getCurrentContextStore() ?? {};
  return await asyncLocalCtx.run(
    {
      ...pctx,
      curTxFunctionId: callnum,
      inNestedTx: pctx.curTxFunctionId !== undefined,
      logger: DBOSExecutor.globalInstance!.ctxLogger,
    },
    callback,
  );
}

export async function runInStepContext<R>(
  pctx: DBOSLocalCtx,
  stepID: number,
  attempt: {
    maxAttempts?: number;
    currentAttempt?: number;
    timeoutSignal?: AbortSignal;
    getCancelSignal: () => AbortSignal;
  },
  callback: () => Promise<R>,
) {
  // Check we are in a workflow context and not in a step / transaction already
  if (!pctx) throw new DBOSInvalidWorkflowTransitionError();
  if (!isInWorkflowCtx(pctx)) throw new DBOSInvalidWorkflowTransitionError();

  const { maxAttempts, currentAttempt, timeoutSignal, getCancelSignal } = attempt;
  const stepStatus: StepStatus = {
    stepID: stepID,
    currentAttempt: currentAttempt,
    maxAttempts: currentAttempt ? maxAttempts : undefined,
    timeoutSignal: timeoutSignal,
    get cancelSignal() {
      return getCancelSignal();
    },
  };

  return await runWithParentContext(
    pctx,
    {
      stepStatus: stepStatus,
      curStepFunctionId: stepID,
      logger: DBOSExecutor.globalInstance!.ctxLogger,
    },
    callback,
  );
}
