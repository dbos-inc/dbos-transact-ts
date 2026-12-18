import { DBOS, StatusString } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import {
  Event,
  generateDBOSTestConfig,
  recoverWorkflow,
  reexecuteWorkflowById,
  setUpDBOSTestSysDb,
  testUnlessSharded,
  usingSharding,
} from './helpers';
import { Client, PoolClient } from 'pg';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { SystemDatabase } from '../src/system_database';
import * as workflowArchive from '../src/workflow_archive';

// A management call made from a workflow body commits together with its step record.

const QUEUE = 'management_steps_queue';

function sysdb(): SystemDatabase {
  return DBOSExecutor.globalInstance!.systemDatabase;
}

function transientError(): Error {
  return Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
}

async function steps(workflowID: string): Promise<[number, string][]> {
  return ((await DBOS.listWorkflowSteps(workflowID)) ?? []).map((s) => [s.functionID, s.name]);
}

async function statusOf(workflowID: string): Promise<string | undefined> {
  return (await DBOS.getWorkflowStatus(workflowID))?.status;
}

async function forksOf(workflowID: string): Promise<string[]> {
  return (await DBOS.listWorkflows({ forkedFrom: workflowID })).map((w) => w.workflowID);
}

type Recorder = (client: PoolClient, workflowID: string, functionID: number, functionName: string) => Promise<void>;

/** Make the step record of functionName fail once, inside the call's transaction. */
function failRecordOnce(functionName: string) {
  const db = sysdb() as unknown as { recordOperationResultInternal: Recorder };
  const original = db.recordOperationResultInternal.bind(db);
  let armed = true;
  jest.spyOn(db, 'recordOperationResultInternal').mockImplementation((...args: Parameters<Recorder>) => {
    if (armed && args[3] === functionName) {
      armed = false;
      return Promise.reject(new Error('crash before checkpoint commit'));
    }
    return original(...args);
  });
}

async function recover<T>(workflowID: string): Promise<T> {
  await sysdb().setWorkflowStatus(workflowID, StatusString.PENDING, true);
  return (await recoverWorkflow(workflowID)).getResult() as Promise<T>;
}

async function delayed(): Promise<string> {
  const handle = await DBOS.startWorkflow(target, { queueName: QUEUE, enqueueOptions: { delaySeconds: 3600 } })();
  return handle.workflowID;
}

async function done(): Promise<string> {
  const workflowID = randomUUID();
  await DBOS.withNextWorkflowID(workflowID, () => target());
  return workflowID;
}

const one = DBOS.registerStep(() => Promise.resolve(1), { name: 'ms_one' });

const target = DBOS.registerWorkflow(async () => (await one()) + (await one()), { name: 'ms_target' });

const forker = DBOS.registerWorkflow(
  async (targetID: string, startStep: number) => (await DBOS.forkWorkflow(targetID, startStep)).workflowID,
  { name: 'ms_forker' },
);

const rewinder = DBOS.registerWorkflow(async (targetID: string) => (await DBOS.rewindWorkflow(targetID)).workflowID, {
  name: 'ms_rewinder',
});

let resumedRuns = 0;
const countedTarget = DBOS.registerWorkflow(
  () => {
    resumedRuns += 1;
    return Promise.resolve('done');
  },
  { name: 'ms_counted_target' },
);

const resumer = DBOS.registerWorkflow(
  async (targetID: string) => {
    await DBOS.resumeWorkflow(targetID);
  },
  { name: 'ms_resumer' },
);

const canceller = DBOS.registerWorkflow(
  async (targetID: string, cancelChildren: boolean) => {
    await DBOS.cancelWorkflow(targetID, { cancelChildren });
  },
  { name: 'ms_canceller' },
);

const deleter = DBOS.registerWorkflow(
  async (targetID: string) => {
    await DBOS.deleteWorkflow(targetID);
  },
  { name: 'ms_deleter' },
);

const prioritizer = DBOS.registerWorkflow(
  async (targetID: string) => {
    await DBOS.setWorkflowPriority(targetID, 7);
  },
  { name: 'ms_prioritizer' },
);

const importer = DBOS.registerWorkflow(
  async () => {
    try {
      await DBOS.importArchivedWorkflow('never-archived', 1);
    } catch (e) {
      return (e as Error).message;
    }
    return 'imported';
  },
  { name: 'ms_importer' },
);

const updater = DBOS.registerWorkflow(
  async (missingID: string) => {
    try {
      await DBOS.updateWorkflowAttributes(missingID, { a: 1 });
    } catch (e) {
      return (e as Error).message;
    }
    return 'updated';
  },
  { name: 'ms_updater' },
);

type Action = 'cancel' | 'resume' | 'delete';

async function act(action: Action, workflowID: string): Promise<void> {
  if (action === 'cancel') {
    await DBOS.cancelWorkflow(workflowID);
  } else if (action === 'resume') {
    await DBOS.resumeWorkflow(workflowID);
  } else {
    await DBOS.deleteWorkflow(workflowID);
  }
}

/** The status and owner, read off the system database: from a workflow body, DBOS.getWorkflowStatus is a step. */
async function rowOf(workflowID: string): Promise<{ status: string; owner_xid: string | null }> {
  const { rows } = await sysdb().pool.query<{ status: string; owner_xid: string | null }>(
    `SELECT status, owner_xid FROM "${sysdb().schemaName}".workflow_status WHERE workflow_uuid = $1`,
    [workflowID],
  );
  return rows[0];
}

const selfTargetCalls = { n: 0 };

const actInStep = DBOS.registerStep(
  async (action: Action) => {
    try {
      await act(action, DBOS.workflowID!);
    } catch (e) {
      return (e as Error).message;
    }
    return 'allowed';
  },
  { name: 'ms_act_in_step' },
);

const selfTargeting = DBOS.registerWorkflow(
  async (action: Action, where: 'workflow' | 'step') => {
    selfTargetCalls.n += 1;
    const workflowID = DBOS.workflowID!;
    const before = await rowOf(workflowID);
    let message: string;
    if (where === 'step') {
      message = await actInStep(action);
    } else {
      try {
        await act(action, workflowID);
        message = 'allowed';
      } catch (e) {
        message = (e as Error).message;
      }
    }
    // Neither the status nor the ownership changed.
    const after = await rowOf(workflowID);
    if (after.status !== StatusString.PENDING || after.owner_xid !== before.owner_xid) {
      return 'changed';
    }
    return message;
  },
  { name: 'ms_self_targeting' },
);

const selfTargetingAll = DBOS.registerWorkflow(
  async () => {
    const workflowID = DBOS.workflowID!;
    const messages: string[] = [];
    for (const call of [
      () => DBOS.cancelWorkflows([workflowID]),
      () => DBOS.resumeWorkflow(workflowID),
      () => DBOS.deleteWorkflows([workflowID]),
    ]) {
      try {
        await call();
      } catch (e) {
        messages.push((e as Error).message);
      }
    }
    return messages;
  },
  { name: 'ms_self_targeting_all' },
);

// A tree whose nodes wait for `release`, each announcing it started.
const tree = { release: new Event(), started: new Map<string, Event>() };

const waitForRelease = DBOS.registerStep(() => tree.release.wait(), { name: 'ms_wait' });

const node = DBOS.registerWorkflow(
  async (children: [string, string[]][]) => {
    for (const [child, grandchildren] of children) {
      await DBOS.startWorkflow(node, { workflowID: child })(grandchildren.map((g) => [g, []]));
    }
    tree.started.get(DBOS.workflowID!)?.set();
    await waitForRelease();
  },
  { name: 'ms_node' },
);

const cascadeSibling = DBOS.registerWorkflow(
  async () => {
    tree.started.get(DBOS.workflowID!)?.set();
    await waitForRelease();
    return 'sibling';
  },
  { name: 'ms_cascade_sibling' },
);

const cascadeCaller = DBOS.registerWorkflow(
  async (action: 'cancel' | 'delete', rootID: string, siblingID: string) => {
    let message: string;
    try {
      if (action === 'cancel') {
        await DBOS.cancelWorkflow(rootID, { cancelChildren: true });
      } else {
        await DBOS.deleteWorkflow(rootID, true);
      }
      message = 'allowed';
    } catch (e) {
      message = (e as Error).message;
    }
    // Nothing in the tree changed.
    for (const id of [rootID, siblingID, DBOS.workflowID!]) {
      if ((await rowOf(id))?.status !== StatusString.PENDING) {
        return `${id} changed`;
      }
    }
    return message;
  },
  { name: 'ms_cascade_caller' },
);

const cascadeRoot = DBOS.registerWorkflow(
  async (action: 'cancel' | 'delete', siblingID: string, callerID: string) => {
    const sibling = await DBOS.startWorkflow(cascadeSibling, { workflowID: siblingID })();
    await tree.started.get(siblingID)!.wait();
    const message = await (
      await DBOS.startWorkflow(cascadeCaller, { workflowID: callerID })(action, DBOS.workflowID!, siblingID)
    ).getResult();
    tree.release.set();
    await sibling.getResult();
    return message;
  },
  { name: 'ms_cascade_root' },
);

interface Targets {
  delayed: string;
  cancelled: string;
  forked: string;
  rewound: string;
  deleted: string;
  queue: string;
}

async function targets(): Promise<Targets> {
  const delayedID = await delayed();
  const cancelledID = await delayed();
  await DBOS.cancelWorkflow(cancelledID);
  return {
    delayed: delayedID,
    cancelled: cancelledID,
    forked: await done(),
    rewound: await done(),
    deleted: await done(),
    queue: `q-${randomUUID()}`,
  };
}

const manager = DBOS.registerWorkflow(
  async (t: Targets) => {
    await DBOS.registerQueue(t.queue);
    // Void calls resolve to undefined on both the first run and replay, even when the checkpoint stores null.
    await expect(DBOS.setWorkflowDelay(t.delayed, { delaySeconds: 7200 })).resolves.toBeUndefined();
    await expect(DBOS.setWorkflowPriority(t.delayed, 3)).resolves.toBeUndefined();
    await expect(DBOS.updateWorkflowAttributes(t.delayed, { k: 'v' })).resolves.toBeUndefined();
    await expect(DBOS.cancelWorkflow(t.delayed)).resolves.toBeUndefined();
    await DBOS.resumeWorkflow(t.cancelled);
    await expect(DBOS.cancelWorkflows([t.cancelled])).resolves.toBeUndefined();
    await DBOS.resumeWorkflows([t.cancelled]);
    await DBOS.forkWorkflow(t.forked, 1);
    await DBOS.rewindWorkflow(t.rewound);
    await DBOS.deleteWorkflows([t.deleted]);
    await DBOS.deleteQueue(t.queue);
  },
  { name: 'ms_manager' },
);

// The system-database writes the manager's calls make.
const MANAGEMENT_WRITES = [
  'upsertQueue',
  'setWorkflowDelay',
  'setWorkflowPriority',
  'updateWorkflowAttributes',
  'cancelWorkflows',
  'resumeWorkflows',
  'bulkForkWorkflows',
  'rewindWorkflow',
  'deleteWorkflows',
  'deleteQueue',
] as const;

// The step IDs and names these calls record, which workflow histories depend on.
const PINNED_STEPS: [number, string][] = [
  [0, 'DBOS.registerQueue'],
  [1, 'DBOS.setWorkflowDelay'],
  [2, 'DBOS.setWorkflowPriority'],
  [3, 'DBOS.updateWorkflowAttributes'],
  [4, 'DBOS.cancelWorkflow'],
  [5, 'DBOS.resumeWorkflow'],
  [6, 'DBOS.cancelWorkflow'],
  [7, 'DBOS.resumeWorkflow'],
  [8, 'DBOS.forkWorkflow'],
  [9, 'DBOS.rewindWorkflow'],
  [10, 'DBOS.deleteWorkflow'],
  [11, 'DBOS.deleteQueue'],
];

const registrar = DBOS.registerWorkflow(async (name: string) => (await DBOS.registerQueue(name)).name, {
  name: 'ms_registrar',
});

describe('management-steps', () => {
  let config: DBOSConfig;

  beforeAll(() => {
    config = generateDBOSTestConfig();
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    resumedRuns = 0;
    selfTargetCalls.n = 0;
    tree.release = new Event();
    tree.started = new Map();
    await setUpDBOSTestSysDb(config);
    await DBOS.launch();
    await DBOS.registerQueue(QUEUE);
  });

  afterEach(async () => {
    tree.release.set();
    jest.restoreAllMocks();
    await DBOS.shutdown();
  });

  testUnlessSharded('fork-commits-with-its-step', async () => {
    const targetID = await done();
    failRecordOnce('DBOS.forkWorkflow');
    const handle = await DBOS.startWorkflow(forker)(targetID, 1);
    await expect(handle.getResult()).rejects.toThrow('crash before checkpoint commit');
    // The failed record rolled the fork back with it.
    expect(await forksOf(targetID)).toEqual([]);
    expect(await steps(handle.workflowID)).toEqual([]);

    const forkID = await recover<string>(handle.workflowID);
    expect(await forksOf(targetID)).toEqual([forkID]);
    expect(await steps(handle.workflowID)).toEqual([[0, 'DBOS.forkWorkflow']]);
    await expect(DBOS.retrieveWorkflow(forkID).getResult()).resolves.toBe(2);

    // A replay returns the recorded fork and forks nothing more.
    await expect((await reexecuteWorkflowById(handle.workflowID)).getResult()).resolves.toBe(forkID);
    expect(await forksOf(targetID)).toEqual([forkID]);
  });

  testUnlessSharded('resume-commits-with-its-step', async () => {
    const targetID = (
      await DBOS.startWorkflow(countedTarget, { queueName: QUEUE, enqueueOptions: { delaySeconds: 3600 } })()
    ).workflowID;
    await DBOS.cancelWorkflow(targetID);
    expect(await statusOf(targetID)).toBe(StatusString.CANCELLED);

    failRecordOnce('DBOS.resumeWorkflow');
    const handle = await DBOS.startWorkflow(resumer)(targetID);
    await expect(handle.getResult()).rejects.toThrow('crash before checkpoint commit');
    expect(await statusOf(targetID)).toBe(StatusString.CANCELLED);

    await recover(handle.workflowID);
    await expect(DBOS.retrieveWorkflow(targetID).getResult()).resolves.toBe('done');
    expect(await steps(handle.workflowID)).toEqual([[0, 'DBOS.resumeWorkflow']]);
    expect(resumedRuns).toBe(1);

    // A replay returns the recorded resume without resuming the target again.
    const resume = jest.spyOn(sysdb(), 'resumeWorkflows');
    await (await reexecuteWorkflowById(handle.workflowID)).getResult();
    expect(resume).not.toHaveBeenCalled();
    expect(resumedRuns).toBe(1);
  });

  testUnlessSharded('cancel-commits-with-its-step', async () => {
    const targetID = await delayed();
    failRecordOnce('DBOS.cancelWorkflow');
    const handle = await DBOS.startWorkflow(canceller)(targetID, false);
    await expect(handle.getResult()).rejects.toThrow('crash before checkpoint commit');
    expect(await statusOf(targetID)).toBe(StatusString.DELAYED);

    await recover(handle.workflowID);
    expect(await statusOf(targetID)).toBe(StatusString.CANCELLED);
    expect(await steps(handle.workflowID)).toEqual([[0, 'DBOS.cancelWorkflow']]);
  });

  testUnlessSharded('delete-forgets-the-running-workflow-once-its-step-commits', async () => {
    const targetID = await done();
    const entry = sysdb().registerRunningWorkflow(targetID);
    try {
      failRecordOnce('DBOS.deleteWorkflow');
      const handle = await DBOS.startWorkflow(deleter)(targetID);
      await expect(handle.getResult()).rejects.toThrow('crash before checkpoint commit');
      // The rolled-back delete leaves the workflow in place, and running.
      expect(await statusOf(targetID)).toBe(StatusString.SUCCESS);
      expect(sysdb().checkForRunningWorkflow(targetID)).toBe(true);

      await recover(handle.workflowID);
      expect(await statusOf(targetID)).toBeUndefined();
      expect(sysdb().checkForRunningWorkflow(targetID)).toBe(false);
      expect(await steps(handle.workflowID)).toEqual([[0, 'DBOS.deleteWorkflow']]);
    } finally {
      entry.release();
    }
  });

  testUnlessSharded('set-priority-commits-with-its-step', async () => {
    const targetID = await delayed();
    const priority = async () => (await DBOS.getWorkflowStatus(targetID))?.priority;
    const before = await priority();
    failRecordOnce('DBOS.setWorkflowPriority');
    const handle = await DBOS.startWorkflow(prioritizer)(targetID);
    await expect(handle.getResult()).rejects.toThrow('crash before checkpoint commit');
    expect(await priority()).toBe(before);

    const update = jest.spyOn(sysdb(), 'setWorkflowPriority');
    await recover(handle.workflowID);
    expect(await priority()).toBe(7);
    expect(update).toHaveBeenCalledTimes(1);
    expect(await steps(handle.workflowID)).toEqual([[0, 'DBOS.setWorkflowPriority']]);
  });

  testUnlessSharded.each(['fork', 'rewind'] as const)(
    'transient-error-in-the-transaction-is-retried-%s',
    async (op) => {
      const targetID = await done();
      const method = op === 'fork' ? 'forkWorkflow' : 'rewindWorkflow';
      const db = sysdb() as unknown as Record<string, (...args: unknown[]) => Promise<unknown>>;
      const original = db[method].bind(db);
      let calls = 0;
      // Fails after the work ran on the step's connection, so the retry must find it rolled back.
      jest.spyOn(db, method).mockImplementation(async (...args: unknown[]) => {
        const result = await original(...args);
        calls += 1;
        if (calls === 1) {
          throw transientError();
        }
        return result;
      });

      const handle =
        op === 'fork' ? await DBOS.startWorkflow(forker)(targetID, 1) : await DBOS.startWorkflow(rewinder)(targetID);
      const resultID = await handle.getResult();
      expect(calls).toBe(2);
      const recorded = (await DBOS.listWorkflowSteps(handle.workflowID))!;
      expect(recorded[0].name).toBe(op === 'fork' ? 'DBOS.forkWorkflow' : 'DBOS.rewindWorkflow');
      expect(recorded[0].error).toBeNull();
      if (op === 'fork') {
        expect(await forksOf(targetID)).toEqual([resultID]);
      }
      await expect(DBOS.retrieveWorkflow(resultID).getResult()).resolves.toBe(2);
    },
  );

  // The fork and its step commit, then the connection drops before the commit is acknowledged.
  testUnlessSharded('a-lost-commit-acknowledgement-replays-the-recorded-step', async () => {
    const targetID = await done();
    const db = sysdb() as unknown as { recordOperationResultInternal: Recorder };
    const record = db.recordOperationResultInternal.bind(db);
    const recordedFork = new WeakSet<PoolClient>();
    jest.spyOn(db, 'recordOperationResultInternal').mockImplementation((...args: Parameters<Recorder>) => {
      if (args[3] === 'DBOS.forkWorkflow') {
        recordedFork.add(args[0]);
      }
      return record(...args);
    });
    let fired = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const query = Client.prototype.query as (...args: unknown[]) => Promise<unknown>;
    jest.spyOn(Client.prototype, 'query').mockImplementation(async function (this: PoolClient, ...args: unknown[]) {
      const result = await query.apply(this, args);
      // Committed: lose the acknowledgement once.
      if (args[0] === 'COMMIT' && recordedFork.has(this) && fired === 0) {
        fired += 1;
        throw transientError();
      }
      return result;
    });

    const handle = await DBOS.startWorkflow(forker)(targetID, 1);
    const forkID = await handle.getResult();
    expect(fired).toBe(1);
    expect(await forksOf(targetID)).toEqual([forkID]);
    const recorded = (await DBOS.listWorkflowSteps(handle.workflowID))!;
    expect(recorded[0].name).toBe('DBOS.forkWorkflow');
    expect(recorded[0].error).toBeNull();
    await expect(DBOS.retrieveWorkflow(forkID).getResult()).resolves.toBe(2);
  });

  // Work run ahead of the step's transaction (the archive read, which fails with no archive configured) is the step's recorded error.
  test('a-failing-before-hook-is-recorded-and-replayed', async () => {
    const reads = jest.spyOn(workflowArchive, 'readArchivedWorkflow');
    const handle = await DBOS.startWorkflow(importer)();
    const message = await handle.getResult();
    expect(message).toContain('No workflow archive is configured');
    expect(reads).toHaveBeenCalledTimes(1);
    const recorded = (await DBOS.listWorkflowSteps(handle.workflowID))!;
    expect(recorded.map((s) => s.name)).toEqual(['DBOS.importArchivedWorkflow']);
    expect(recorded[0].error?.message).toBe(message);

    // A replay raises it without reading again.
    await expect((await reexecuteWorkflowById(handle.workflowID)).getResult()).resolves.toBe(message);
    expect(reads).toHaveBeenCalledTimes(1);
  });

  testUnlessSharded('cascade-cancel-from-a-workflow', async () => {
    const [root, childA, childB, grandchild] = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    for (const id of [root, childA, childB, grandchild]) {
      tree.started.set(id, new Event());
    }
    await DBOS.startWorkflow(node, { workflowID: root })([
      [childA, [grandchild]],
      [childB, []],
    ]);
    for (const started of tree.started.values()) {
      await started.wait();
    }

    // The cascade is one transaction: a failure reading the last level undoes the levels above.
    const db = sysdb() as unknown as { directChildrenTxn(client: unknown, ids: string[]): Promise<string[]> };
    const original = db.directChildrenTxn.bind(db);
    const spy = jest.spyOn(db, 'directChildrenTxn').mockImplementation((client, ids) => {
      if (ids.length === 1 && ids[0] === grandchild) {
        return Promise.reject(new Error('children read failed'));
      }
      return original(client, ids);
    });
    await expect(DBOS.cancelWorkflow(root, { cancelChildren: true })).rejects.toThrow('children read failed');
    spy.mockRestore();
    for (const id of tree.started.keys()) {
      expect(await statusOf(id)).toBe(StatusString.PENDING);
    }

    const handle = await DBOS.startWorkflow(canceller)(root, true);
    await handle.getResult();
    for (const id of tree.started.keys()) {
      expect(await statusOf(id)).toBe(StatusString.CANCELLED);
    }
    expect(await steps(handle.workflowID)).toEqual([[0, 'DBOS.cancelWorkflow']]);
  });

  const actions = ['cancel', 'resume', 'delete'] as const;
  const wheres = ['workflow', 'step'] as const;
  test.each(actions.flatMap((a) => wheres.map((w) => [a, w] as const)))(
    'workflow-cannot-%s-itself-from-its-%s',
    async (action, where) => {
      const handle = await DBOS.startWorkflow(selfTargeting)(action, where);
      const message = await handle.getResult();
      expect(message).toBe(`Workflow ${handle.workflowID} cannot ${action} itself`);
      expect(await statusOf(handle.workflowID)).toBe(StatusString.SUCCESS);
      const recorded = (await DBOS.listWorkflowSteps(handle.workflowID))!;
      expect(recorded).toHaveLength(1);
      if (where === 'workflow') {
        // The refusal is the step's recorded answer.
        expect(recorded[0].error?.message).toBe(message);
      } else {
        expect(recorded[0].output).toBe(message);
      }

      // A replay raises the recorded refusal without calling the operation again.
      const method = { cancel: 'cancelWorkflows', resume: 'resumeWorkflows', delete: 'deleteWorkflows' } as const;
      const operation = jest.spyOn(sysdb(), method[action]);
      await expect((await reexecuteWorkflowById(handle.workflowID)).getResult()).resolves.toBe(message);
      expect(operation).not.toHaveBeenCalled();
      expect(selfTargetCalls.n).toBe(2);
    },
  );

  test('workflow-cannot-target-itself-recorded-under-each-step-name', async () => {
    const handle = await DBOS.startWorkflow(selfTargetingAll)();
    const workflowID = handle.workflowID;
    await expect(handle.getResult()).resolves.toEqual([
      `Workflow ${workflowID} cannot cancel itself`,
      `Workflow ${workflowID} cannot resume itself`,
      `Workflow ${workflowID} cannot delete itself`,
    ]);
    const recorded = (await DBOS.listWorkflowSteps(workflowID))!;
    expect(recorded.map((s) => s.name)).toEqual(['DBOS.cancelWorkflow', 'DBOS.resumeWorkflow', 'DBOS.deleteWorkflow']);
    expect(recorded.every((s) => s.error !== null)).toBe(true);
  });

  testUnlessSharded.each(['cancel', 'delete'] as const)('cascade-cannot-reach-the-caller-%s', async (action) => {
    const [root, sibling, caller] = [randomUUID(), randomUUID(), randomUUID()];
    tree.started.set(sibling, new Event());
    const message = await (
      await DBOS.startWorkflow(cascadeRoot, { workflowID: root })(action, sibling, caller)
    ).getResult();
    expect(message).toBe(`Workflow ${caller} cannot ${action} itself: the cascade from an ancestor reaches it`);
    for (const id of [root, sibling, caller]) {
      expect(await statusOf(id)).toBe(StatusString.SUCCESS);
    }
    const recorded = (await DBOS.listWorkflowSteps(caller))!;
    expect(recorded.map((s) => s.name)).toEqual([action === 'cancel' ? 'DBOS.cancelWorkflow' : 'DBOS.deleteWorkflow']);
    expect(recorded[0].error?.message).toBe(message);
  });

  test('update-missing-workflow-attributes-is-recorded', async () => {
    const missingID = randomUUID();
    const handle = await DBOS.startWorkflow(updater)(missingID);
    const message = await handle.getResult();
    expect(message).toContain(missingID);
    const recorded = (await DBOS.listWorkflowSteps(handle.workflowID))!;
    expect(recorded.map((s) => s.name)).toEqual(['DBOS.updateWorkflowAttributes']);
    expect(recorded[0].error?.message).toBe(message);

    // Once the workflow exists, a replay still raises the recorded error.
    await DBOS.withNextWorkflowID(missingID, () => target());
    await expect((await reexecuteWorkflowById(handle.workflowID)).getResult()).resolves.toBe(message);
    expect((await DBOS.getWorkflowStatus(missingID))?.attributes ?? null).toBeNull();
  });

  test('management-step-ids-and-names', async () => {
    const t = await targets();
    const handle = await DBOS.startWorkflow(manager)(t);
    await handle.getResult();
    const recorded = (await DBOS.listWorkflowSteps(handle.workflowID))!;
    expect(recorded.map((s) => [s.functionID, s.name])).toEqual(PINNED_STEPS);
    expect(recorded.every((s) => s.error === null)).toBe(true);
    // Every call but the queue registration and the fork returns nothing.
    const returning = ['DBOS.registerQueue', 'DBOS.forkWorkflow'];
    expect(recorded.filter((s) => !returning.includes(s.name)).every((s) => (s.output ?? null) === null)).toBe(true);
    expect(await forksOf(t.forked)).toHaveLength(1);

    // A replay performs none of them again.
    const repeated: string[] = [];
    const db = sysdb() as unknown as Record<string, (...args: unknown[]) => Promise<unknown>>;
    for (const method of MANAGEMENT_WRITES) {
      const original = db[method].bind(db);
      jest.spyOn(db, method).mockImplementation((...args: unknown[]) => {
        repeated.push(method);
        return original(...args);
      });
    }
    await expect((await reexecuteWorkflowById(handle.workflowID)).getResult()).resolves.toBeUndefined();
    expect(repeated).toEqual([]);
    expect(await steps(handle.workflowID)).toEqual(PINNED_STEPS);
    expect(await forksOf(t.forked)).toHaveLength(1);
  });

  // A call holding its step's transaction must do all its reads on that connection:
  // a second checkout from the pool can wait forever once every connection is held.
  testUnlessSharded('management-calls-open-no-second-connection', async () => {
    const t = await targets();
    const db = sysdb();
    const held = new AsyncLocalStorage<{ n: number }>();
    const nested: string[] = [];

    const runStep = db.runTransactionalStep.bind(db);
    jest.spyOn(db, 'runTransactionalStep').mockImplementation((...args) => held.run({ n: 0 }, () => runStep(...args)));
    const connect = db.pool.connect.bind(db.pool) as () => Promise<PoolClient>;
    jest.spyOn(db.pool, 'connect').mockImplementation(((...args: unknown[]) => {
      // pg's own pool.query checks out with a callback: counted below as the query.
      if (args.length > 0) {
        return (connect as (...a: unknown[]) => unknown)(...args);
      }
      const state = held.getStore();
      return connect().then((client) => {
        if (state !== undefined) {
          if (state.n > 0) nested.push('connect');
          state.n += 1;
          const release = client.release.bind(client);
          client.release = (err?: Error | boolean) => {
            state.n -= 1;
            release(err);
          };
        }
        return client;
      });
    }) as never);
    const query = db.pool.query.bind(db.pool) as (...args: unknown[]) => unknown;
    jest.spyOn(db.pool, 'query').mockImplementation((...args: unknown[]) => {
      const state = held.getStore();
      if (state !== undefined && state.n > 0) nested.push(String(args[0]));
      return query(...args);
    });

    const handle = await DBOS.startWorkflow(manager)(t);
    await handle.getResult();
    expect(await steps(handle.workflowID)).toEqual(PINNED_STEPS);
    expect(nested).toEqual([]);
  });
});

// As many workflows as free pool connections register queues at once, each holding a connection for its step: none may need a second one.
describe('management-steps-small-pool', () => {
  const workflows = 2;
  let config: DBOSConfig;

  beforeAll(() => {
    const base = generateDBOSTestConfig();
    // The notifications listener holds one connection for as long as DBOS runs.
    config = { ...base, systemDatabasePoolSize: workflows + (base.useListenNotify === false ? 0 : 1) };
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    // The background-job lock holds a connection while its jobs wait for another, starving a pool this small for its connect timeout.
    jest
      .spyOn(SystemDatabase.prototype, 'backgroundJobLock')
      .mockImplementation(async (_jobName, callback) => await callback(undefined));
    await setUpDBOSTestSysDb(config);
    await DBOS.launch();
  });

  afterEach(async () => {
    await DBOS.shutdown();
    jest.restoreAllMocks();
  });

  (usingSharding() ? test.skip : test)('concurrent-register-queue-with-a-small-pool', async () => {
    const names = Array.from({ length: workflows }, () => `small_pool_${randomUUID().slice(0, 8)}`);
    let timer: NodeJS.Timeout | undefined;
    const hung = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('registerQueue hung')), 30000);
    });
    try {
      const results = await Promise.race([
        Promise.all(names.map(async (n) => (await DBOS.startWorkflow(registrar)(n)).getResult())),
        hung,
      ]);
      expect(results).toEqual(names);
    } finally {
      clearTimeout(timer);
    }
  });
});
