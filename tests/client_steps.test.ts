import { randomUUID } from 'crypto';
import { Client } from 'pg';
import { DBOS, DBOSClient, StatusString } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import { sendIdempotencyKey } from '../src/context';
import * as enterprise from '../src/enterprise';
import { buildEnqueueStatus, insertEnqueueStatus } from '../src/enqueue_options';
import { DBOSJSON } from '../src/serialization';
import { SystemDatabase } from '../src/system_database';
import { DBOSWorkflowIDInUseError } from '../src/error';
import { dbRetryConfig, globalParams } from '../src/utils';
import {
  generateDBOSTestConfig,
  recoverWorkflow,
  setUpDBOSTestSysDb,
  setWfAndChildrenToPending,
  usingSharding,
} from './helpers';

// Client calls made from a workflow body are steps of that workflow; anywhere else they run directly.
describe('client-steps', () => {
  let config: DBOSConfig;
  let client: DBOSClient;

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    DBOS.setConfig(config);
    await setUpDBOSTestSysDb(config);
    await DBOS.launch();
    client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
  });

  afterAll(async () => {
    await client.destroy();
    await DBOS.shutdown();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  // The client's own system database, to count the calls it makes.
  const clientSysdb = () => (client as unknown as { systemDatabase: SystemDatabase }).systemDatabase;
  const stepsOf = async (workflowID: string) => (await DBOS.listWorkflowSteps(workflowID))!;
  const replay = async (workflowID: string) => {
    await setWfAndChildrenToPending(workflowID);
    return await (await recoverWorkflow(workflowID)).getResult();
  };

  const targetWorkflow = DBOS.registerWorkflow(
    async () => {
      await DBOS.setEvent('key', 'value');
      await DBOS.writeStream('stream', 'first');
      await DBOS.writeStream('stream', 'second');
      await DBOS.closeStream('stream');
      return 'done';
    },
    { name: 'csTarget' },
  );

  DBOS.registerWorkflow(async (_at: Date, _ctx: unknown) => Promise.resolve(), {
    name: 'csScheduled',
  });

  const aStep = DBOS.registerStep(async () => Promise.resolve('step'), { name: 'csStep' });

  interface Targets {
    workflowID: string;
    queue: string;
    schedule: string;
  }

  // Calls a client method from its body, catching its error, and returns the error's message if it threw.
  let call: (t: Targets) => Promise<unknown> = () => Promise.resolve();
  const callingWorkflow = DBOS.registerWorkflow(
    async (t: Targets) => {
      try {
        await call(t);
        return null;
      } catch (e) {
        return (e as Error).message;
      }
    },
    { name: 'csCalling' },
  );

  // Returns what `call` returns, letting its error through.
  const returningWorkflow = DBOS.registerWorkflow(async (t: Targets) => await call(t), { name: 'csReturning' });

  // A step that calls a client method, catching its error, and returns the error's message if it threw.
  let stepCall: (t: Targets) => Promise<unknown> = () => Promise.resolve();
  const callingStep = DBOS.registerStep(
    async (t: Targets) => {
      try {
        return await stepCall(t);
      } catch (e) {
        return (e as Error).message;
      }
    },
    { name: 'csCallingStep' },
  );
  const steppingWorkflow = DBOS.registerWorkflow(async (t: Targets) => await callingStep(t), { name: 'csStepping' });

  const YEARLY = '0 0 1 1 *';
  const newTargets = async (): Promise<Targets> => {
    const handle = await DBOS.startWorkflow(targetWorkflow)();
    await handle.getResult();
    const t = {
      workflowID: handle.workflowID,
      queue: `cs-queue-${randomUUID()}`,
      schedule: `cs-sched-${randomUUID()}`,
    };
    await client.registerQueue(t.queue);
    await client.createSchedule({ scheduleName: t.schedule, workflowName: 'csScheduled', schedule: YEARLY });
    return t;
  };

  interface StepCase {
    steps: string[];
    call: (t: Targets) => Promise<unknown>;
    // The error the call throws, recorded as the step's outcome.
    error?: RegExp;
    sharded?: false;
  }

  const cases: Record<string, StepCase> = {
    enqueue: {
      steps: ['DBOSClient.enqueue'],
      call: (t) => client.enqueue({ queueName: t.queue, workflowName: 'csTarget', shardKey: DBOS.shardKey }),
    },
    enqueuePortable: {
      steps: ['DBOSClient.enqueuePortable'],
      call: (t) =>
        client.enqueuePortable({ queueName: t.queue, workflowName: 'csTarget', shardKey: DBOS.shardKey }, []),
    },
    getResult: { steps: ['DBOSClient.getResult'], call: (t) => client.retrieveWorkflow(t.workflowID).getResult() },
    getStatus: { steps: ['DBOSClient.getStatus'], call: (t) => client.retrieveWorkflow(t.workflowID).getStatus() },
    waitFirst: {
      steps: ['DBOSClient.waitFirst'],
      call: (t) => client.waitFirst([client.retrieveWorkflow(t.workflowID)]),
    },
    waitAll: { steps: ['DBOSClient.waitAll'], call: (t) => client.waitAll([client.retrieveWorkflow(t.workflowID)]) },
    send: { steps: ['DBOSClient.send'], call: (t) => client.send(t.workflowID, 'message') },
    getEvent: { steps: ['DBOSClient.getEvent'], call: (t) => client.getEvent(t.workflowID, 'key') },
    cancelWorkflow: { steps: ['DBOSClient.cancelWorkflow'], call: (t) => client.cancelWorkflow(t.workflowID) },
    cancelWorkflows: { steps: ['DBOSClient.cancelWorkflows'], call: (t) => client.cancelWorkflows([t.workflowID]) },
    updateWorkflowAttributes: {
      steps: ['DBOSClient.updateWorkflowAttributes'],
      call: (t) => client.updateWorkflowAttributes(t.workflowID, { a: 1 }),
    },
    setWorkflowPriority: {
      steps: ['DBOSClient.setWorkflowPriority'],
      call: (t) => client.setWorkflowPriority(t.workflowID, 1),
    },
    setWorkflowDelay: { steps: ['DBOSClient.setWorkflowDelay'], call: (t) => client.setWorkflowDelay(t.workflowID, 1) },
    deleteWorkflow: { steps: ['DBOSClient.deleteWorkflow'], call: (t) => client.deleteWorkflow(t.workflowID) },
    deleteWorkflows: { steps: ['DBOSClient.deleteWorkflows'], call: (t) => client.deleteWorkflows([t.workflowID]) },
    resumeWorkflow: { steps: ['DBOSClient.resumeWorkflow'], call: (t) => client.resumeWorkflow(t.workflowID) },
    resumeWorkflows: { steps: ['DBOSClient.resumeWorkflows'], call: (t) => client.resumeWorkflows([t.workflowID]) },
    rewindWorkflow: { steps: ['DBOSClient.rewindWorkflow'], call: (t) => client.rewindWorkflow(t.workflowID) },
    forkWorkflow: { steps: ['DBOSClient.forkWorkflow'], call: (t) => client.forkWorkflow(t.workflowID, 1) },
    importArchivedWorkflow: {
      steps: ['DBOSClient.importArchivedWorkflow'],
      call: (t) => client.importArchivedWorkflow(t.workflowID, 0),
      error: /archive/i,
    },
    getWorkflow: { steps: ['DBOSClient.getWorkflow'], call: (t) => client.getWorkflow(t.workflowID) },
    listWorkflows: {
      steps: ['DBOSClient.listWorkflows'],
      call: (t) => client.listWorkflows({ workflowIDs: [t.workflowID] }),
    },
    listQueuedWorkflows: { steps: ['DBOSClient.listQueuedWorkflows'], call: () => client.listQueuedWorkflows({}) },
    listWorkflowSteps: { steps: ['DBOSClient.listWorkflowSteps'], call: (t) => client.listWorkflowSteps(t.workflowID) },
    readStreamOffset: {
      steps: ['DBOSClient.readStreamOffset'],
      call: (t) => client.readStreamOffset(t.workflowID, 'stream', 0),
    },
    storeExternalObject: {
      steps: ['DBOSClient.storeExternalObject'],
      call: (t) => client.storeExternalObject('value', { ownerWorkflowID: t.workflowID }),
      error: /External objects require externalStores/,
    },
    registerQueue: { steps: ['DBOSClient.registerQueue'], call: (t) => client.registerQueue(`${t.queue}-registered`) },
    deleteQueue: { steps: ['DBOSClient.deleteQueue'], call: (t) => client.deleteQueue(t.queue) },
    listQueues: { steps: ['DBOSClient.listQueues'], call: () => client.listQueues() },
    createSchedule: {
      steps: ['DBOSClient.createSchedule'],
      call: (t) =>
        client.createSchedule({ scheduleName: `${t.schedule}-created`, workflowName: 'csScheduled', schedule: YEARLY }),
    },
    listSchedules: { steps: ['DBOSClient.listSchedules'], call: () => client.listSchedules() },
    getSchedule: { steps: ['DBOSClient.getSchedule'], call: (t) => client.getSchedule(t.schedule) },
    deleteSchedule: { steps: ['DBOSClient.deleteSchedule'], call: (t) => client.deleteSchedule(t.schedule) },
    pauseSchedule: { steps: ['DBOSClient.pauseSchedule'], call: (t) => client.pauseSchedule(t.schedule) },
    resumeSchedule: { steps: ['DBOSClient.resumeSchedule'], call: (t) => client.resumeSchedule(t.schedule) },
    updateSchedule: {
      steps: ['DBOSClient.updateSchedule'],
      call: (t) => client.updateSchedule(t.schedule, { schedule: YEARLY }),
    },
    applySchedules: {
      steps: ['DBOSClient.applySchedules'],
      call: (t) =>
        client.applySchedules([
          { scheduleName: `${t.schedule}-applied`, workflowName: 'csScheduled', schedule: YEARLY },
        ]),
    },
    listApplicationVersions: {
      steps: ['DBOSClient.listApplicationVersions'],
      call: () => client.listApplicationVersions(),
    },
    getLatestApplicationVersion: {
      steps: ['DBOSClient.getLatestApplicationVersion'],
      call: () => client.getLatestApplicationVersion(),
    },
    setLatestApplicationVersion: {
      steps: ['DBOSClient.setLatestApplicationVersion'],
      call: () => client.setLatestApplicationVersion(globalParams.appVersion),
    },
    renameApplication: {
      steps: ['DBOSClient.renameApplication'],
      call: () => client.renameApplication('client-steps-old-app', 'client-steps-app'),
      // A sharded system database does not support renaming an application.
      sharded: false,
    },
  };

  test.each(Object.keys(cases))('%s from a workflow body is a step', async (name) => {
    const c = cases[name];
    if (usingSharding() && c.sharded === false) return;
    const t = await newTargets();
    call = c.call;
    const handle = await DBOS.startWorkflow(callingWorkflow)(t);
    const thrown = await handle.getResult();
    if (c.error) {
      expect(thrown).toMatch(c.error);
    } else {
      expect(thrown).toBeNull();
    }
    const steps = await stepsOf(handle.workflowID);
    expect(steps.map((s) => s.name)).toEqual(c.steps);
    expect(steps.map((s) => s.functionID)).toEqual(c.steps.map((_, i) => i));
    expect(steps.map((s) => s.error?.message ?? null)).toEqual(c.steps.map(() => (c.error ? thrown : null)));

    if (name === 'enqueue') {
      // The enqueued workflow is a child of the calling workflow, with a child's ID under the caller's
      // application name, and the step names it.
      const childID = `${config.name}:${handle.workflowID}-0`;
      expect((await client.listWorkflows({ parentWorkflowID: handle.workflowID })).map((w) => w.workflowID)).toEqual([
        childID,
      ]);
      expect(steps[0].childWorkflowID).toBe(childID);
      expect(steps[0].output).toBeNull();
    }
  });

  test('a replay returns the recorded result and makes no call; a call from a step is no step of its own', async () => {
    const t = await newTargets();
    const listWorkflows = jest.spyOn(clientSysdb(), 'listWorkflows');
    stepCall = async (targets) => (await client.listWorkflows({ workflowIDs: [targets.workflowID] })).length;
    call = async (targets) => {
      const found = await client.listWorkflows({ workflowIDs: [targets.workflowID] });
      expect(await callingStep(targets)).toBe(1);
      return found.map((w) => w.workflowID);
    };
    const handle = await DBOS.startWorkflow(returningWorkflow)(t);
    expect(await handle.getResult()).toEqual([t.workflowID]);
    expect(listWorkflows).toHaveBeenCalledTimes(2);
    const steps = await stepsOf(handle.workflowID);
    expect(steps.map((s) => [s.functionID, s.name])).toEqual([
      [0, 'DBOSClient.listWorkflows'],
      [1, 'csCallingStep'],
    ]);
    expect((steps[0].output as { workflowID: string }[]).map((w) => w.workflowID)).toEqual([t.workflowID]);

    listWorkflows.mockClear();
    expect(await replay(handle.workflowID)).toEqual([t.workflowID]);
    expect(listWorkflows).not.toHaveBeenCalled();

    // A failing call is recorded as the step's error, and a replay rethrows it without calling again.
    listWorkflows.mockRejectedValue(new Error('listing failed'));
    call = () => client.listWorkflows({});
    const failed = await DBOS.startWorkflow(callingWorkflow)(t);
    expect(await failed.getResult()).toBe('listing failed');
    expect(listWorkflows).toHaveBeenCalledTimes(1);
    expect((await stepsOf(failed.workflowID)).map((s) => [s.name, s.error?.message])).toEqual([
      ['DBOSClient.listWorkflows', 'listing failed'],
    ]);
    listWorkflows.mockRestore();
    const replayed = jest.spyOn(clientSysdb(), 'listWorkflows');
    expect(await replay(failed.workflowID)).toBe('listing failed');
    expect(replayed).not.toHaveBeenCalled();
  });

  test('a handle a step returns is rebuilt from the recorded ID', async () => {
    const t = await newTargets();
    const resume = jest.spyOn(clientSysdb(), 'resumeWorkflows');
    call = async (targets) => {
      const handle = await client.resumeWorkflow(targets.workflowID);
      expect(await handle.getResult()).toBe('done');
      return handle.workflowID;
    };
    const handle = await DBOS.startWorkflow(returningWorkflow)(t);
    expect(await handle.getResult()).toBe(t.workflowID);
    expect((await stepsOf(handle.workflowID)).map((s) => s.name)).toEqual([
      'DBOSClient.resumeWorkflow',
      'DBOSClient.getResult',
    ]);
    expect(resume).toHaveBeenCalledTimes(1);
    expect(await replay(handle.workflowID)).toBe(t.workflowID);
    expect(resume).toHaveBeenCalledTimes(1);
  });

  test('enqueue from a workflow records its child, and a replay does not enqueue again', async () => {
    const t = await newTargets();
    const inserts = jest.spyOn(clientSysdb(), 'initWorkflowStatus');
    call = async (targets) => {
      const child = await client.enqueue({
        queueName: targets.queue,
        workflowName: 'csTarget',
        shardKey: DBOS.shardKey,
      });
      await aStep();
      return child.workflowID;
    };
    const handle = await DBOS.startWorkflow(returningWorkflow)(t);
    const childID = `${config.name}:${handle.workflowID}-0`;
    expect(await handle.getResult()).toBe(childID);
    expect(inserts).toHaveBeenCalledTimes(1);
    expect((await stepsOf(handle.workflowID)).map((s) => [s.name, s.childWorkflowID])).toEqual([
      ['DBOSClient.enqueue', childID],
      ['csStep', null],
    ]);
    expect((await client.getWorkflow(childID))?.parentWorkflowID).toBe(handle.workflowID);

    expect(await replay(handle.workflowID)).toBe(childID);
    expect(inserts).toHaveBeenCalledTimes(1);

    // An enqueue that fails is recorded as the step's error, and names no child.
    inserts.mockRejectedValue(new Error('enqueue failed'));
    const failed = await DBOS.startWorkflow(returningWorkflow)(t);
    await expect(failed.getResult()).rejects.toThrow('enqueue failed');
    expect((await stepsOf(failed.workflowID)).map((s) => [s.name, s.childWorkflowID, s.error?.message])).toEqual([
      ['DBOSClient.enqueue', null, 'enqueue failed'],
    ]);
  });

  test('the enqueue step recognizes its own child when it runs again', async () => {
    const t = await newTargets();
    const childID = `rerun-${randomUUID()}`;
    const options = {
      queueName: t.queue,
      workflowName: 'csTarget',
      workflowID: childID,
      workflowIDReusePolicy: 'reject' as const,
    };
    // On a sharded database a client enqueue names its key; the child takes its parent's.
    call = () => client.enqueue({ ...options, shardKey: DBOS.shardKey });
    const handle = await DBOS.startWorkflow(callingWorkflow)(t);
    expect(await handle.getResult()).toBeNull();
    const parentKey = (await DBOS.getWorkflowStatus(handle.workflowID))?.shardKey;

    const db = new Client({ connectionString: config.systemDatabaseUrl });
    await db.connect();
    try {
      // The child's creator_xid names the parent's step: application, parent key, parent ID, step ID.
      const appName = DBOSExecutor.globalInstance!.systemDatabase.appName ?? '';
      const row = await db.query<{ creator_xid: string }>(
        'SELECT creator_xid FROM dbos.workflow_status WHERE workflow_uuid = $1',
        [childID],
      );
      expect(row.rows.map((r) => r.creator_xid)).toEqual([`${appName}:${parentKey ?? ''}:${handle.workflowID}:0`]);

      // The step inserted its child, then crashed before it was recorded: running it again is no reuse.
      await db.query('DELETE FROM dbos.operation_outputs WHERE workflow_uuid = $1', [handle.workflowID]);
    } finally {
      await db.end();
    }
    expect(await replay(handle.workflowID)).toBeNull();
    expect((await stepsOf(handle.workflowID)).map((s) => [s.name, s.childWorkflowID])).toEqual([
      ['DBOSClient.enqueue', childID],
    ]);

    // A caller outside a workflow did not create the row.
    await expect(client.enqueue({ ...options, shardKey: parentKey })).rejects.toBeInstanceOf(DBOSWorkflowIDInUseError);
  });

  test('an enqueue retried after its insert committed recognizes its own row', async () => {
    const t = await newTargets();
    const sysdb = clientSysdb();
    const workflowID = randomUUID();
    const options = { workflowIDReusePolicy: 'reject' as const };
    const status = await buildEnqueueStatus({ queueName: t.queue, workflowName: 'csTarget', workflowID }, DBOSJSON, []);
    const creatorXid = randomUUID();
    // The first insert commits, but its acknowledgement is lost, so the caller retries the same enqueue.
    expect(await insertEnqueueStatus(sysdb, status, options, creatorXid)).toBe(workflowID);
    expect(await insertEnqueueStatus(sysdb, status, options, creatorXid)).toBe(workflowID);
    expect((await client.listWorkflows({ workflowIDs: [workflowID] })).length).toBe(1);
    // Another enqueue of the same ID is a reuse.
    await expect(insertEnqueueStatus(sysdb, status, options, randomUUID())).rejects.toBeInstanceOf(
      DBOSWorkflowIDInUseError,
    );
  });

  // The message IDs stored for a destination.
  const messageUUIDs = async (destinationID: string) => {
    const db = new Client({ connectionString: config.systemDatabaseUrl });
    await db.connect();
    try {
      const rows = await db.query<{ message_uuid: string }>(
        'SELECT message_uuid FROM dbos.notifications WHERE destination_uuid = $1',
        [destinationID],
      );
      return rows.rows.map((r) => r.message_uuid);
    } finally {
      await db.end();
    }
  };
  const shardKeyOf = async (workflowID: string) => (await DBOS.getWorkflowStatus(workflowID))?.shardKey;
  const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

  test('a client send key names the sender, with its shard key when it has one, and the step', () => {
    expect(sendIdempotencyKey('order-123', undefined, 2)).toBe('order-123::2::0');
    expect(sendIdempotencyKey('order-123', 'eu-w1', 2)).toBe('5:eu-w1:order-123::2::0');
    // The length counts code points, not UTF-16 units.
    expect(sendIdempotencyKey('order-123', 'é😀', 2)).toBe('2:é😀:order-123::2::0');
  });

  test('a client send from a workflow stores a key derived from its step; a caller key wins', async () => {
    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    let current: { appName?: string; callerKey?: string; destinationKey?: string } = {};
    call = async (targets) => {
      await aStep();
      const named = jest.replaceProperty(sysdb, 'appName', current.appName);
      try {
        await client.send(targets.workflowID, 'message', undefined, current.callerKey, {
          shardKey: current.destinationKey,
        });
      } finally {
        named.restore();
      }
    };
    const sendFrom = async (appName: string | undefined, callerKey?: string) => {
      const t = await newTargets();
      current = { appName, callerKey, destinationKey: await shardKeyOf(t.workflowID) };
      const handle = await DBOS.startWorkflow(callingWorkflow)(t);
      expect(await handle.getResult()).toBeNull();
      expect((await stepsOf(handle.workflowID)).map((s) => [s.functionID, s.name])).toEqual([
        [0, 'csStep'],
        [1, 'DBOSClient.send'],
      ]);
      const senderKey = await shardKeyOf(handle.workflowID);
      const sender =
        senderKey === undefined ? handle.workflowID : `${[...senderKey].length}:${senderKey}:${handle.workflowID}`;
      return { sender, destination: t.workflowID, stored: await messageUUIDs(t.workflowID) };
    };

    let sent = await sendFrom('billing');
    expect(sent.stored).toEqual([`billing:${sent.sender}::1::0::${sent.destination}`]);
    for (const nameless of [undefined, '']) {
      sent = await sendFrom(nameless);
      expect(sent.stored).toEqual([`${sent.sender}::1::0::${sent.destination}`]);
    }

    const callerKey = `caller-${randomUUID()}`;
    sent = await sendFrom('billing', callerKey);
    expect(sent.stored).toEqual([`${callerKey}::${sent.destination}`]);
  });

  test('a client send whose step runs again after a crash delivers its message once', async () => {
    const t = await newTargets();
    const destinationKey = await shardKeyOf(t.workflowID);
    const sends = jest.spyOn(clientSysdb(), 'sendDirect');
    call = (targets) => client.send(targets.workflowID, 'message', undefined, undefined, { shardKey: destinationKey });
    const handle = await DBOS.startWorkflow(callingWorkflow)(t);
    expect(await handle.getResult()).toBeNull();

    // The message committed, then the process died before the step was recorded.
    const db = new Client({ connectionString: config.systemDatabaseUrl });
    await db.connect();
    try {
      await db.query('DELETE FROM dbos.operation_outputs WHERE workflow_uuid = $1', [handle.workflowID]);
    } finally {
      await db.end();
    }
    expect(await replay(handle.workflowID)).toBeNull();
    expect(sends).toHaveBeenCalledTimes(2);
    expect((await stepsOf(handle.workflowID)).map((s) => s.name)).toEqual(['DBOSClient.send']);
    expect((await messageUUIDs(t.workflowID)).length).toBe(1);
  });

  test('a client send through Conductor from a workflow is handed the derived key', async () => {
    const sent: (string | undefined)[] = [];
    class RecordingClient {
      checkConnection() {
        return Promise.resolve();
      }
      stop() {
        return Promise.resolve();
      }
      send(_destinationID: string, _message: unknown, _topic: string | undefined, idempotencyKey: string | undefined) {
        sent.push(idempotencyKey);
        return Promise.resolve();
      }
    }
    const loader = jest.replaceProperty(enterprise.enterpriseLoader, 'override', () => ({
      ConductorWebsocket: class {},
      ConductorClient: RecordingClient,
      AutoUpgradePass: class {},
      ShardedSystemDatabase: class {},
      Suspend: class {},
      ExternalStorage: class {},
      Archiver: class {},
      readArchivedWorkflow: () => Promise.resolve(() => Promise.resolve()),
    }));
    const viaConductor = await DBOSClient.create({ conductorKey: 'k', applicationName: 'a' });
    loader.restore();
    try {
      const callerKey = `caller-${randomUUID()}`;
      call = async (targets) => {
        await viaConductor.send(targets.workflowID, 'message');
        await viaConductor.send(targets.workflowID, 'message', undefined, callerKey);
      };
      const handle = await DBOS.startWorkflow(callingWorkflow)(await newTargets());
      expect(await handle.getResult()).toBeNull();
      const appName = DBOSExecutor.globalInstance!.systemDatabase.appName;
      const senderKey = await shardKeyOf(handle.workflowID);
      const derived = `${appName ? `${appName}:` : ''}${sendIdempotencyKey(handle.workflowID, senderKey, 0)}`;
      expect(sent).toEqual([derived, callerKey]);

      // Outside a workflow body the client derives no key.
      await viaConductor.send('destination', 'message');
      expect(sent[2]).toBeUndefined();
    } finally {
      await viaConductor.destroy();
    }
  });

  test('a client send outside a workflow body keeps a random message ID', async () => {
    const t = await newTargets();
    const shardKey = await shardKeyOf(t.workflowID);
    await client.send(t.workflowID, 'message', undefined, undefined, { shardKey });
    await client.send(t.workflowID, 'message', undefined, undefined, { shardKey });
    // A send from a step is no step of its own, and derives no key either.
    stepCall = (targets) => client.send(targets.workflowID, 'message', undefined, undefined, { shardKey });
    const stepped = await DBOS.startWorkflow(steppingWorkflow)(t);
    await stepped.getResult();
    const key = `caller-${randomUUID()}`;
    await client.send(t.workflowID, 'message', undefined, key, { shardKey });
    const stored = await messageUUIDs(t.workflowID);
    expect(stored.length).toBe(4);
    expect(stored.filter((u) => UUID.test(u)).length).toBe(3);
    expect(stored).toContain(`${key}::${t.workflowID}`);
  });

  test('forkWorkflow from a workflow takes the assigned ID before its step', async () => {
    const t = await newTargets();
    const forkID = randomUUID();
    call = (targets) =>
      DBOS.withNextWorkflowID(forkID, async () => {
        const forked = await client.forkWorkflow(targets.workflowID, 1);
        // The assigned ID went to the fork, so this child takes a derived ID.
        const child = await DBOS.startWorkflow(targetWorkflow)();
        return [forked, child.workflowID];
      });
    const handle = await DBOS.startWorkflow(returningWorkflow)(t);
    expect(await handle.getResult()).toEqual([forkID, `${handle.workflowID}-1`]);
    const steps = await stepsOf(handle.workflowID);
    expect(steps[0].name).toBe('DBOSClient.forkWorkflow');
    expect(steps[0].output).toBe(forkID);
    expect(await DBOS.retrieveWorkflow(forkID).getResult()).toBe('done');

    // A replay returns the recorded fork, and still consumes the assigned ID.
    expect(await replay(handle.workflowID)).toEqual([forkID, `${handle.workflowID}-1`]);
    expect((await client.listWorkflows({ forkedFrom: t.workflowID })).map((w) => w.workflowID)).toEqual([forkID]);

    // Replay the fork and start the child live, as recovery from a crash between them would.
    const live = await DBOS.forkWorkflow<unknown>(handle.workflowID, 1);
    expect(await live.getResult()).toEqual([forkID, `${live.workflowID}-1`]);
  });

  test('registerQueue from a workflow is rebuilt from its step on replay', async () => {
    const name = `cs-recorded-${randomUUID()}`;
    const upserts = jest.spyOn(clientSysdb(), 'upsertQueue');
    call = async () => {
      const queue = await client.registerQueue(name, { workerConcurrency: 3 });
      return queue.workerConcurrency;
    };
    const handle = await DBOS.startWorkflow(returningWorkflow)(await newTargets());
    expect(await handle.getResult()).toBe(3);
    expect((await stepsOf(handle.workflowID)).map((s) => s.name)).toEqual(['DBOSClient.registerQueue']);

    await client.registerQueue(name, { workerConcurrency: 4 });
    upserts.mockClear();
    expect(await replay(handle.workflowID)).toBe(3);
    expect(upserts).not.toHaveBeenCalled();
  });

  test('readStream from a workflow records each value to the workflow database', async () => {
    const t = await newTargets();
    const reads = jest.spyOn(clientSysdb(), 'readStreamValue');
    const recordedOnClient = jest.spyOn(clientSysdb(), 'recordOperationResult');
    const readAll = async (targets: Targets) => {
      const values: string[] = [];
      for await (const v of client.readStream<string>(targets.workflowID, 'stream')) values.push(v);
      return values;
    };
    stepCall = readAll;
    call = async (targets) => {
      const values = await readAll(targets);
      expect(await callingStep(targets)).toEqual(values);
      return values;
    };
    const handle = await DBOS.startWorkflow(returningWorkflow)(t);
    expect(await handle.getResult()).toEqual(['first', 'second']);
    // One step per value read from the body and one for the end of the stream; the read in a step records nothing.
    const steps = await stepsOf(handle.workflowID);
    expect(steps.map((s) => [s.functionID, s.name])).toEqual([
      [0, 'DBOSClient.readStream'],
      [1, 'DBOSClient.readStream'],
      [2, 'DBOSClient.readStream'],
      [3, 'csCallingStep'],
    ]);
    expect(steps.slice(0, 2).map((s) => s.output)).toEqual(['first', 'second']);
    expect(recordedOnClient).not.toHaveBeenCalled();

    reads.mockClear();
    expect(await replay(handle.workflowID)).toEqual(['first', 'second']);
    expect(reads).not.toHaveBeenCalled();
  });

  // Runs a call in its own transaction on the system database, committed when the call succeeds.
  const inTransaction = async <R>(fn: (db: Client) => Promise<R>): Promise<R> => {
    const db = new Client({ connectionString: config.systemDatabaseUrl });
    await db.connect();
    try {
      await db.query('BEGIN');
      const result = await fn(db);
      await db.query('COMMIT');
      return result;
    } finally {
      await db.end();
    }
  };

  interface RefusedCase {
    call: (t: Targets) => Promise<unknown>;
    // The error the call throws in a step, when it cannot succeed in this test setup.
    stepError?: RegExp;
    sharded?: false;
  }

  const refused: Record<string, RefusedCase> = {
    enqueueInTransaction: {
      call: (t) =>
        inTransaction((db) => client.enqueueInTransaction(db, { queueName: t.queue, workflowName: 'csTarget' })),
    },
    enqueuePortableInTransaction: {
      call: (t) =>
        inTransaction((db) =>
          client.enqueuePortableInTransaction(db, { queueName: t.queue, workflowName: 'csTarget' }, []),
        ),
      sharded: false,
    },
    sendInTransaction: {
      call: (t) => inTransaction((db) => client.sendInTransaction(db, t.workflowID, 'message')),
    },
    // No external store is configured, so in a step the call gets as far as the store lookup.
    loadExternalObject: {
      call: () => client.loadExternalObject({} as never),
      stepError: /External objects require externalStores/,
    },
    triggerSchedule: { call: (t) => client.triggerSchedule(t.schedule) },
    backfillSchedule: { call: (t) => client.backfillSchedule(t.schedule, new Date(0), new Date(1)) },
  };

  test.each(Object.keys(refused))('%s is refused in a workflow body, before it takes a step ID', async (name) => {
    const c = refused[name];
    if (usingSharding() && c.sharded === false) return;
    const t = await newTargets();
    // The next step gets the step ID the refused call would have taken.
    call = async (targets) => {
      try {
        await c.call(targets);
      } finally {
        await aStep();
      }
    };
    const handle = await DBOS.startWorkflow(callingWorkflow)(t);
    expect(await handle.getResult()).toBe(`DBOSClient.${name} cannot be called from a workflow; call it from a step`);
    expect((await stepsOf(handle.workflowID)).map((s) => [s.name, s.functionID])).toEqual([['csStep', 0]]);

    // Allowed in a step.
    stepCall = async (targets) => {
      await c.call(targets);
      return 'allowed';
    };
    const stepped = await DBOS.startWorkflow(steppingWorkflow)(t);
    const result = await stepped.getResult();
    if (c.stepError) {
      expect(result).toMatch(c.stepError);
    } else {
      expect(result).toBe('allowed');
    }
  });

  test('concurrent client calls in a workflow body take their step IDs in call order', async () => {
    const t = await newTargets();
    const created = `cs-sched-${randomUUID()}`;
    const steps = [
      'DBOSClient.createSchedule',
      'DBOSClient.listQueues',
      'DBOSClient.updateSchedule',
      'DBOSClient.listQueues',
      'DBOSClient.applySchedules',
      'DBOSClient.listQueues',
    ];
    call = async (targets) =>
      await Promise.all([
        client.createSchedule({ scheduleName: created, workflowName: 'csScheduled', schedule: YEARLY, context: 1 }),
        client.listQueues(),
        client.updateSchedule(targets.schedule, { context: 2 }),
        client.listQueues(),
        client.applySchedules([
          { scheduleName: `${created}-applied`, workflowName: 'csScheduled', schedule: YEARLY, context: 3 },
        ]),
        client.listQueues(),
      ]);
    const handle = await DBOS.startWorkflow(callingWorkflow)(t);
    expect(await handle.getResult()).toBeNull();
    expect((await stepsOf(handle.workflowID)).map((s) => [s.name, s.functionID])).toEqual(
      steps.map((name, i) => [name, i]),
    );
    expect(await replay(handle.workflowID)).toBeNull();
  });

  // Each call, and the system database method that drops its connection once; `onPool`, a method of its pool.
  const retried: Record<
    string,
    { sysdbMethod: string; call: (t: Targets) => Promise<unknown>; sharded?: false; onPool?: true }
  > = {
    updateSchedule: {
      sysdbMethod: 'updateSchedule',
      call: (t) => client.updateSchedule(t.schedule, { context: 'updated' }),
    },
    // A queue write retries its own transaction, so the connection drops inside it.
    registerQueue: { sysdbMethod: 'connect', call: (t) => client.registerQueue(`${t.queue}-registered`) },
    deleteQueue: { sysdbMethod: 'query', call: (t) => client.deleteQueue(t.queue), onPool: true },
    listQueues: { sysdbMethod: 'listQueues', call: () => client.listQueues() },
    listApplicationVersions: { sysdbMethod: 'listApplicationVersions', call: () => client.listApplicationVersions() },
    renameApplication: {
      sysdbMethod: 'renameApplication',
      call: () => client.renameApplication('client-steps-old-app', 'client-steps-app'),
      // A sharded system database does not support renaming an application.
      sharded: false,
    },
  };

  test.each(Object.keys(retried))('%s retries a dropped connection within a workflow, steps included', async (name) => {
    const r = retried[name];
    if (usingSharding() && r.sharded === false) return;
    const saved = dbRetryConfig.initialBackoffSec;
    dbRetryConfig.initialBackoffSec = 0.05;
    try {
      // Created before the connection drops: newTargets registers a queue itself.
      const bodyTargets = await newTargets();
      const stepTargets = await newTargets();
      const sysdb = (r.onPool ? clientSysdb().pool : clientSysdb()) as unknown as Record<
        string,
        (...args: unknown[]) => Promise<unknown>
      >;
      const real = sysdb[r.sysdbMethod].bind(sysdb);
      let failures = 0;
      jest.spyOn(sysdb, r.sysdbMethod).mockImplementation(async (...args: unknown[]) => {
        if (failures++ === 0) throw new Error('read ECONNRESET');
        return await real(...args);
      });

      call = r.call;
      const body = await DBOS.startWorkflow(callingWorkflow)(bodyTargets);
      expect(await body.getResult()).toBeNull();
      expect((await stepsOf(body.workflowID)).map((s) => [s.name, s.error?.message ?? null])).toEqual([
        [`DBOSClient.${name}`, null],
      ]);
      expect(failures).toBe(2);

      failures = 0;
      stepCall = async (targets) => {
        await r.call(targets);
        return 'done';
      };
      const stepped = await DBOS.startWorkflow(steppingWorkflow)(stepTargets);
      expect(await stepped.getResult()).toBe('done');
      expect(failures).toBe(2);
    } finally {
      dbRetryConfig.initialBackoffSec = saved;
    }
  });

  test('a negative or zero enqueue delay enqueues at once; a positive one delays', async () => {
    // Nothing dequeues this queue, so each workflow keeps the status its enqueue gave it.
    const queueName = 'unconsumed_queue';
    const statuses = async (delaySeconds: number) => {
      const viaClient = await client.enqueue({ queueName, workflowName: 'csTarget', delaySeconds });
      const viaStart = await DBOS.startWorkflow(targetWorkflow, { queueName, enqueueOptions: { delaySeconds } })();
      return [(await viaClient.getStatus())?.status, (await viaStart.getStatus())?.status];
    };
    expect(await statuses(-1)).toEqual([StatusString.ENQUEUED, StatusString.ENQUEUED]);
    expect(await statuses(0)).toEqual([StatusString.ENQUEUED, StatusString.ENQUEUED]);
    expect(await statuses(60)).toEqual([StatusString.DELAYED, StatusString.DELAYED]);
  });
});
