// This test covers various system DB settings for the Postgres version
//  Basically, will it function without notifications, by falling back to polling?
//  Does the notification work if polling is so slow as to be discounted?

import { DBOS, DBOSClient, DBOSConfig } from '../src';
import { DBOSExecutor } from '../src/dbos-executor';
import { DBOSWorkflowCancelledError, DBOSWorkflowConflictError } from '../src/error';
import { runWithTopContext } from '../src/context';
import { sleepms } from '../src/utils';
import { generateDBOSTestConfig, setUpDBOSTestSysDb, describeUnlessSharded, endTestPool } from './helpers';

import { randomUUID } from 'node:crypto';
import { Client, Pool } from 'pg';
import { clearDebugTriggers, DEBUG_TRIGGER_INITWF_COMMIT, setDebugTrigger } from '../src/debugpoint';

// We cover:  Things that wait within the DB: getResult, Send/Recv, Get/set event
//
// These are tried inside/outside a workflow (when that matters)
//  and with an immediate result, a delayed result, and lapsed timeout (if applicable).

class PGSDBTests {
  @DBOS.workflow()
  static async doRecv(topic: string, timeout: number) {
    return await DBOS.recv(topic, timeout);
  }

  @DBOS.workflow()
  static async doRecvWithOptions(topic: string, timeout: number, pollingIntervalMs: number) {
    return await DBOS.recv(topic, { timeoutSeconds: timeout, pollingIntervalMs });
  }

  @DBOS.workflow()
  static async doSend(wfid: string, topic: string, msg: string, delay?: number) {
    if (delay) await sleepms(delay);
    return await DBOS.send(wfid, msg, topic);
  }

  @DBOS.workflow()
  static async doGetEvent(wfid: string, topic: string, timeout: number) {
    return await DBOS.getEvent(wfid, topic, timeout);
  }

  @DBOS.workflow()
  static async doGetEventWithOptions(wfid: string, topic: string, timeout: number, pollingIntervalMs: number) {
    return await DBOS.getEvent(wfid, topic, { timeoutSeconds: timeout, pollingIntervalMs });
  }

  @DBOS.workflow()
  static async doSetEvent(topic: string, val: string, delay?: number) {
    if (delay) await sleepms(delay);
    return await DBOS.setEvent(topic, val);
  }

  @DBOS.workflow()
  static async returnAResult(res: string, delay?: number) {
    if (delay) await sleepms(delay);
    return res;
  }

  @DBOS.workflow()
  static async doGetResult(wfid: string, timeout: number) {
    return await DBOS.getResult(wfid, timeout);
  }

  @DBOS.workflow()
  static async doWaitAll(wfids: string[]) {
    const handles = wfids.map((wfid) => DBOS.retrieveWorkflow<string>(wfid));
    const resultHandles = await DBOS.waitAll(handles);
    return resultHandles.map((handle) => handle.workflowID);
  }

  @DBOS.workflow()
  static async doGetResultWithOptions(wfid: string, timeout: number, pollingIntervalMs: number) {
    return await DBOS.getResult(wfid, { timeoutSeconds: timeout, pollingIntervalMs });
  }

  @DBOS.workflow()
  static async doRecvFromChild() {
    await PGSDBTests.doSend(DBOS.workflowID!, 'topic', 'msg');
    const ct = Date.now();
    await expect(DBOS.recv('topic', 10000)).resolves.toBe('msg');
    expect(Date.now() - ct).toBeLessThan(2000);
  }
}

const sysDB = () => DBOSExecutor.globalInstance!.systemDatabase;

async function doTheNonWFTimeoutTest() {
  let ct = Date.now();

  ct = Date.now();
  await expect(DBOS.getEvent('nosuchwfid', 'key', 0.1)).resolves.toBeNull();
  expect(Date.now() - ct).toBeLessThan(2000);

  // Recv cannot be tested, as it must be inside a workflow

  ct = Date.now();
  await expect(DBOS.getResult('nosuchwfid', 0.1)).resolves.toBeNull();
  expect(Date.now() - ct).toBeLessThan(2000);
}

async function doTheNonWFInstantTest() {
  let ct = Date.now();

  ct = Date.now();
  const wfid1 = randomUUID();
  await DBOS.withNextWorkflowID(wfid1, async () => {
    await PGSDBTests.doSetEvent('key', 'val');
  });
  await expect(DBOS.getEvent(wfid1, 'key', 10000)).resolves.toBe('val');
  expect(Date.now() - ct).toBeLessThan(2000);

  // Recv cannot be tested, as it must be inside a workflow

  const wfid2 = randomUUID();
  await DBOS.withNextWorkflowID(wfid2, async () => {
    await PGSDBTests.returnAResult('result');
  });
  ct = Date.now();
  await expect(DBOS.getResult(wfid2, 10000)).resolves.toBe('result');
  expect(Date.now() - ct).toBeLessThan(2000);
}

async function doTheNonWFDelayedTest() {
  let ct = Date.now();

  ct = Date.now();
  const wfid1 = randomUUID();
  const wfh1 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid1 }).doSetEvent('key', 'val', 100);
  await expect(DBOS.getEvent(wfid1, 'key', 10000)).resolves.toBe('val');
  await wfh1.getResult();
  expect(Date.now() - ct).toBeLessThan(2000);

  // Recv cannot be tested, as it must be inside a workflow

  const wfid3 = randomUUID();
  const wfh3 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid3 }).returnAResult('result', 100);
  ct = Date.now();
  await expect(DBOS.getResult(wfid3, 10000)).resolves.toBe('result');
  await wfh3.getResult();
  expect(Date.now() - ct).toBeLessThan(2000);
}

async function doTheWFTimeoutTest() {
  let ct = Date.now();

  ct = Date.now();
  await expect(PGSDBTests.doGetEvent('nosuchwfid', 'key', 0.1)).resolves.toBeNull();
  expect(Date.now() - ct).toBeLessThan(2000);

  ct = Date.now();
  await expect(PGSDBTests.doRecv('topic', 0.1)).resolves.toBeNull();
  expect(Date.now() - ct).toBeLessThan(2000);

  ct = Date.now();
  await expect(PGSDBTests.doGetResult('nosuchwfid', 0.1)).resolves.toBeNull();
  expect(Date.now() - ct).toBeLessThan(2000);
}

async function doTheWFInstantTest() {
  let ct = Date.now();

  ct = Date.now();
  const wfid1 = randomUUID();
  await DBOS.withNextWorkflowID(wfid1, async () => {
    await PGSDBTests.doSetEvent('key', 'val');
  });
  await expect(PGSDBTests.doGetEvent(wfid1, 'key', 10000)).resolves.toBe('val');
  expect(Date.now() - ct).toBeLessThan(2000);

  await PGSDBTests.doRecvFromChild();

  ct = Date.now();
  await expect(PGSDBTests.doRecv('topic', 0.1)).resolves.toBeNull();
  expect(Date.now() - ct).toBeLessThan(2000);

  const wfid3 = randomUUID();
  await DBOS.withNextWorkflowID(wfid3, async () => {
    await PGSDBTests.returnAResult('result');
  });
  ct = Date.now();
  await expect(PGSDBTests.doGetResult(wfid3, 10000)).resolves.toBe('result');
  expect(Date.now() - ct).toBeLessThan(2000);
}

async function doTheWFDelayedTest() {
  let ct = Date.now();

  ct = Date.now();
  const wfid1 = randomUUID();
  const wfh1 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid1 }).doSetEvent('key', 'val', 100);
  await expect(PGSDBTests.doGetEvent(wfid1, 'key', 10000)).resolves.toBe('val');
  await wfh1.getResult();
  expect(Date.now() - ct).toBeLessThan(2000);

  const wfid2 = randomUUID();
  const wfh2 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid2 }).doRecv('topic', 100000);
  await PGSDBTests.doSend(wfid2, 'topic', 'msg', 100);
  ct = Date.now();
  await expect(wfh2.getResult()).resolves.toBe('msg');
  expect(Date.now() - ct).toBeLessThan(2000);

  const wfid3 = randomUUID();
  const wfh3 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid3 }).returnAResult('result', 100);
  ct = Date.now();
  await expect(PGSDBTests.doGetResult(wfid3, 10000)).resolves.toBe('result');
  await wfh3.getResult();
  expect(Date.now() - ct).toBeLessThan(2000);
}

async function doTheWFCancelTest() {
  let ct = Date.now();

  ct = Date.now();
  const wfid1 = randomUUID();
  const wfh1 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid1 }).doRecv('key', 100000000);
  await sleepms(100);
  await DBOS.cancelWorkflow(wfid1);
  await expect(wfh1.getResult()).rejects.toThrow(DBOSWorkflowCancelledError);
  expect(Date.now() - ct).toBeLessThan(2000);
}

describe('queued-wf-tests-simple', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await DBOS.launch();
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  // Test functions - notification variant
  test('run-sysdb-nopoller', async () => {
    const prev = sysDB().dbPollingIntervalResultMs;
    //sysDB().dbPollingIntervalMs = 1000000;
    //The intent was that this would check the notifier.
    //   But notifier does not exist on WF status table for performance reasons.
    sysDB().dbPollingIntervalResultMs = 1000;
    sysDB().dbPollingIntervalEventMs = 1000;
    sysDB().shouldUseDBNotifications = true;
    await doTheNonWFTimeoutTest();
    await doTheNonWFInstantTest();
    await doTheNonWFDelayedTest();

    await doTheWFTimeoutTest();
    await doTheWFInstantTest();
    await doTheWFDelayedTest();

    await doTheWFCancelTest();
    sysDB().dbPollingIntervalResultMs = prev;
  });

  // Test functions - poller variant
  test('run-sysdb-onlypoller', async () => {
    const prev = sysDB().dbPollingIntervalResultMs;
    sysDB().dbPollingIntervalResultMs = 100;
    sysDB().dbPollingIntervalEventMs = 100;
    sysDB().shouldUseDBNotifications = false;
    await doTheNonWFTimeoutTest();
    await doTheNonWFInstantTest();
    await doTheNonWFDelayedTest();

    await doTheWFTimeoutTest();
    await doTheWFInstantTest();
    await doTheWFDelayedTest();

    await doTheWFCancelTest();
    sysDB().dbPollingIntervalResultMs = prev;
  });

  test('recv does not schedule a timer after its deadline', async () => {
    const database = sysDB();
    const workflowID = randomUUID();
    const durableSleep = database.durableSleepInternal.bind(database);
    const checkCancellation = database.checkIfCanceledLimited.bind(database);
    const now = Date.now;
    let deadline = 0;
    let pollClockReads = 0;
    let polling = false;
    const timer = jest.spyOn(global, 'setTimeout');
    jest.spyOn(database, 'durableSleepInternal').mockImplementationOnce(async (...args) => {
      deadline = await durableSleep(...args);
      return deadline;
    });
    jest.spyOn(database, 'checkIfCanceledLimited').mockImplementationOnce(async (id) => {
      await checkCancellation(id);
      polling = true;
    });
    // Simulate the clock crossing the deadline between consecutive reads in the receive loop.
    jest
      .spyOn(Date, 'now')
      .mockImplementation(() => (polling && DBOS.workflowID === workflowID ? deadline + pollClockReads++ : now()));
    try {
      const handle = await DBOS.startWorkflow(PGSDBTests, { workflowID }).doRecv('empty', 1);
      await expect(handle.getResult()).resolves.toBeNull();
      expect(pollClockReads).toBeGreaterThan(0);
      expect(timer).not.toHaveBeenCalledWith(expect.any(Function), -1);
    } finally {
      jest.restoreAllMocks();
    }
  });

  // recvConsume runs under dbRetry: a retry after a commit whose acknowledgment was lost must return
  // the message already recorded at that function ID, not consume the next one.
  test('recv-consume-is-idempotent-per-function-id', async () => {
    const workflowID = randomUUID();
    await (await DBOS.startWorkflow(PGSDBTests, { workflowID }).returnAResult('done')).getResult();
    await DBOS.send(workflowID, 'first', 'topic');
    await DBOS.send(workflowID, 'second', 'topic');

    const message = (r: { serializedValue: string | null }) =>
      Promise.resolve(DBOSExecutor.globalInstance!.serializer.parse(r.serializedValue));

    const first = await sysDB().recvConsume(workflowID, 7, 'topic', Date.now());
    await expect(message(first)).resolves.toBe('first');
    const again = await sysDB().recvConsume(workflowID, 7, 'topic', Date.now());
    expect(again).toEqual(first);

    const next = await sysDB().recvConsume(workflowID, 8, 'topic', Date.now());
    await expect(message(next)).resolves.toBe('second');
    expect(next.serialization).toBe(first.serialization);
  });

  test('recv-consume-non-owner-throws-conflict-error', async () => {
    const workflowID = randomUUID();
    await (await DBOS.startWorkflow(PGSDBTests, { workflowID }).returnAResult('done')).getResult();
    await DBOS.send(workflowID, 'first', 'topic');

    const first = await sysDB().recvConsume(workflowID, 7, 'topic', Date.now());
    expect(first.serializedValue).toBeDefined();

    // A stale execution calling recvConsume with an outdated owner token must throw DBOSWorkflowConflictError
    await expect(
      runWithTopContext({ workflowId: workflowID, ownerXid: 'stale-owner' }, async () => {
        return await sysDB().recvConsume(workflowID, 7, 'topic', Date.now());
      }),
    ).rejects.toThrow(DBOSWorkflowConflictError);
  });
});

describe('sysdb-no-listen-notify', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = { ...generateDBOSTestConfig(), useListenNotify: false };
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await DBOS.launch();
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('polling-without-listen-notify', async () => {
    expect(sysDB().shouldUseDBNotifications).toBe(false);
    sysDB().dbPollingIntervalResultMs = 100;
    sysDB().dbPollingIntervalEventMs = 100;

    await doTheNonWFTimeoutTest();
    await doTheNonWFInstantTest();
    await doTheNonWFDelayedTest();

    await doTheWFTimeoutTest();
    await doTheWFInstantTest();
    await doTheWFDelayedTest();

    await doTheWFCancelTest();
  });

  test('wait-all-without-listen-notify', async () => {
    expect(sysDB().shouldUseDBNotifications).toBe(false);
    const previousResultInterval = sysDB().dbPollingIntervalResultMs;
    sysDB().dbPollingIntervalResultMs = 100;

    try {
      const wfid1 = randomUUID();
      const wfid2 = randomUUID();
      const handle1 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid1 }).returnAResult('one', 100);
      const handle2 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid2 }).returnAResult('two', 200);
      let ct = Date.now();
      const resultHandles = await DBOS.waitAll([DBOS.retrieveWorkflow(wfid2), DBOS.retrieveWorkflow(wfid1)]);

      expect(resultHandles.map((handle) => handle.workflowID)).toEqual([wfid2, wfid1]);
      expect(Date.now() - ct).toBeLessThan(2000);
      await expect(handle1.getStatus()).resolves.toMatchObject({ status: 'SUCCESS' });
      await expect(handle2.getStatus()).resolves.toMatchObject({ status: 'SUCCESS' });

      const wfid3 = randomUUID();
      const wfid4 = randomUUID();
      const handle3 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid3 }).returnAResult('three', 100);
      const handle4 = await DBOS.startWorkflow(PGSDBTests, { workflowID: wfid4 }).returnAResult('four', 200);
      ct = Date.now();
      const waitHandle = await DBOS.startWorkflow(PGSDBTests).doWaitAll([wfid4, wfid3]);

      await expect(waitHandle.getResult()).resolves.toEqual([wfid4, wfid3]);
      expect(Date.now() - ct).toBeLessThan(2000);
      await expect(handle3.getStatus()).resolves.toMatchObject({ status: 'SUCCESS' });
      await expect(handle4.getStatus()).resolves.toMatchObject({ status: 'SUCCESS' });
    } finally {
      sysDB().dbPollingIntervalResultMs = previousResultInterval;
    }
  });

  test('per-call-polling-interval-options', async () => {
    expect(sysDB().shouldUseDBNotifications).toBe(false);
    const previousResultInterval = sysDB().dbPollingIntervalResultMs;
    const previousEventInterval = sysDB().dbPollingIntervalEventMs;
    sysDB().dbPollingIntervalResultMs = 5000;
    sysDB().dbPollingIntervalEventMs = 5000;

    const assertQuick = (start: number) => {
      expect(Date.now() - start).toBeLessThan(1000);
    };

    try {
      let ct = Date.now();
      const resultWorkflowID = randomUUID();
      const resultHandle = await DBOS.startWorkflow(PGSDBTests, { workflowID: resultWorkflowID }).returnAResult(
        'result',
        100,
      );
      await expect(DBOS.getResult(resultWorkflowID, { pollingIntervalMs: 50 })).resolves.toBe('result');
      assertQuick(ct);
      await resultHandle.getResult({ pollingIntervalMs: 50 });

      ct = Date.now();
      const retrievedWorkflowID = randomUUID();
      const retrievedHandle = await DBOS.startWorkflow(PGSDBTests, { workflowID: retrievedWorkflowID }).returnAResult(
        'retrieved',
        100,
      );
      await expect(
        DBOS.retrieveWorkflow<string>(retrievedWorkflowID).getResult({ pollingIntervalMs: 50 }),
      ).resolves.toBe('retrieved');
      assertQuick(ct);
      await retrievedHandle.getResult({ pollingIntervalMs: 50 });

      ct = Date.now();
      const waitedWorkflowID = randomUUID();
      const waitedHandle = await DBOS.startWorkflow(PGSDBTests, { workflowID: waitedWorkflowID }).returnAResult(
        'waited',
        100,
      );
      const completed = await DBOS.waitFirst([DBOS.retrieveWorkflow(waitedWorkflowID)], { pollingIntervalMs: 50 });
      expect(completed.workflowID).toBe(waitedWorkflowID);
      assertQuick(ct);
      await waitedHandle.getResult({ pollingIntervalMs: 50 });

      ct = Date.now();
      const waitAllWorkflowID = randomUUID();
      const waitAllHandle = await DBOS.startWorkflow(PGSDBTests, { workflowID: waitAllWorkflowID }).returnAResult(
        'wait-all',
        100,
      );
      const waitAllResult = await DBOS.waitAll([DBOS.retrieveWorkflow(waitAllWorkflowID)], { pollingIntervalMs: 50 });
      expect(waitAllResult.map((handle) => handle.workflowID)).toEqual([waitAllWorkflowID]);
      assertQuick(ct);
      await waitAllHandle.getResult({ pollingIntervalMs: 50 });

      ct = Date.now();
      const eventWorkflowID = randomUUID();
      const eventHandle = await DBOS.startWorkflow(PGSDBTests, { workflowID: eventWorkflowID }).doSetEvent(
        'key',
        'value',
        100,
      );
      await expect(DBOS.getEvent(eventWorkflowID, 'key', { timeoutSeconds: 5, pollingIntervalMs: 50 })).resolves.toBe(
        'value',
      );
      assertQuick(ct);
      await eventHandle.getResult({ pollingIntervalMs: 50 });

      ct = Date.now();
      const recvWorkflowID = randomUUID();
      const recvHandle = await DBOS.startWorkflow(PGSDBTests, { workflowID: recvWorkflowID }).doRecvWithOptions(
        'topic',
        5,
        50,
      );
      await sleepms(100);
      await DBOS.send(recvWorkflowID, 'message', 'topic');
      await expect(recvHandle.getResult({ pollingIntervalMs: 50 })).resolves.toBe('message');
      assertQuick(ct);

      const workflowGetResultTargetID = randomUUID();
      const workflowGetResultTarget = await DBOS.startWorkflow(PGSDBTests, {
        workflowID: workflowGetResultTargetID,
      }).returnAResult('workflow-get-result', 100);
      ct = Date.now();
      const workflowGetResultHandle = await DBOS.startWorkflow(PGSDBTests).doGetResultWithOptions(
        workflowGetResultTargetID,
        5,
        50,
      );
      await expect(workflowGetResultHandle.getResult({ pollingIntervalMs: 50 })).resolves.toBe('workflow-get-result');
      assertQuick(ct);
      await workflowGetResultTarget.getResult({ pollingIntervalMs: 50 });

      const workflowGetEventTargetID = randomUUID();
      const workflowGetEventSetter = await DBOS.startWorkflow(PGSDBTests, {
        workflowID: workflowGetEventTargetID,
      }).doSetEvent('workflow-key', 'workflow-event', 100);
      ct = Date.now();
      const workflowGetEventHandle = await DBOS.startWorkflow(PGSDBTests).doGetEventWithOptions(
        workflowGetEventTargetID,
        'workflow-key',
        5,
        50,
      );
      await expect(workflowGetEventHandle.getResult({ pollingIntervalMs: 50 })).resolves.toBe('workflow-event');
      assertQuick(ct);
      await workflowGetEventSetter.getResult({ pollingIntervalMs: 50 });

      const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
      try {
        ct = Date.now();
        const clientResultWorkflowID = randomUUID();
        const clientResultHandle = await DBOS.startWorkflow(PGSDBTests, {
          workflowID: clientResultWorkflowID,
        }).returnAResult('client-result', 100);
        await expect(
          client.retrieveWorkflow<string>(clientResultWorkflowID).getResult({ pollingIntervalMs: 50 }),
        ).resolves.toBe('client-result');
        assertQuick(ct);
        await clientResultHandle.getResult({ pollingIntervalMs: 50 });

        ct = Date.now();
        const clientWaitWorkflowID = randomUUID();
        const clientWaitHandle = await DBOS.startWorkflow(PGSDBTests, {
          workflowID: clientWaitWorkflowID,
        }).returnAResult('client-wait', 100);
        const clientCompleted = await client.waitFirst([client.retrieveWorkflow(clientWaitWorkflowID)], {
          pollingIntervalMs: 50,
        });
        expect(clientCompleted.workflowID).toBe(clientWaitWorkflowID);
        assertQuick(ct);
        await clientWaitHandle.getResult({ pollingIntervalMs: 50 });

        ct = Date.now();
        const clientWaitAllWorkflowID = randomUUID();
        const clientWaitAllHandle = await DBOS.startWorkflow(PGSDBTests, {
          workflowID: clientWaitAllWorkflowID,
        }).returnAResult('client-wait-all', 100);
        const clientWaitAllResult = await client.waitAll([client.retrieveWorkflow(clientWaitAllWorkflowID)], {
          pollingIntervalMs: 50,
        });
        expect(clientWaitAllResult.map((handle) => handle.workflowID)).toEqual([clientWaitAllWorkflowID]);
        assertQuick(ct);
        await clientWaitAllHandle.getResult({ pollingIntervalMs: 50 });

        ct = Date.now();
        const clientEventWorkflowID = randomUUID();
        const clientEventHandle = await DBOS.startWorkflow(PGSDBTests, {
          workflowID: clientEventWorkflowID,
        }).doSetEvent('client-key', 'client-event', 100);
        await expect(
          client.getEvent(clientEventWorkflowID, 'client-key', { timeoutSeconds: 5, pollingIntervalMs: 50 }),
        ).resolves.toBe('client-event');
        assertQuick(ct);
        await clientEventHandle.getResult({ pollingIntervalMs: 50 });
      } finally {
        await client.destroy();
      }
    } finally {
      sysDB().dbPollingIntervalResultMs = previousResultInterval;
      sysDB().dbPollingIntervalEventMs = previousEventInterval;
    }
  });

  test('invalid-polling-interval-options', async () => {
    const invalidIntervals = [0, -1, Number.NaN, Number.POSITIVE_INFINITY];
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      for (const pollingIntervalMs of invalidIntervals) {
        await expect(DBOS.getResult(randomUUID(), { timeoutSeconds: 0, pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(DBOS.getEvent(randomUUID(), 'key', { timeoutSeconds: 0, pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(DBOS.waitFirst([DBOS.retrieveWorkflow(randomUUID())], { pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(DBOS.waitAll([DBOS.retrieveWorkflow(randomUUID())], { pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(DBOS.retrieveWorkflow(randomUUID()).getResult({ pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(DBOS.readStream(randomUUID(), 'key', { pollingIntervalMs }).next()).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(DBOS.readStreamOffset(randomUUID(), 'key', 0, { pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        const invalidRecvHandle = await DBOS.startWorkflow(PGSDBTests).doRecvWithOptions(
          'invalid',
          0,
          pollingIntervalMs,
        );
        await expect(invalidRecvHandle.getResult({ pollingIntervalMs: 50 })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(client.retrieveWorkflow(randomUUID()).getResult({ pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(client.getEvent(randomUUID(), 'key', { timeoutSeconds: 0, pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(client.waitFirst([client.retrieveWorkflow(randomUUID())], { pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(client.waitAll([client.retrieveWorkflow(randomUUID())], { pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(client.readStream(randomUUID(), 'key', { pollingIntervalMs }).next()).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
        await expect(client.readStreamOffset(randomUUID(), 'key', 0, { pollingIntervalMs })).rejects.toThrow(
          'pollingIntervalMs must be a positive finite number',
        );
      }

      // Stream reads additionally refuse a sub-millisecond interval, which would spin on the database.
      const tooSmall = 0.5;
      await expect(DBOS.readStream(randomUUID(), 'key', { pollingIntervalMs: tooSmall }).next()).rejects.toThrow(
        'pollingIntervalMs must be at least 1 millisecond',
      );
      await expect(DBOS.readStreamOffset(randomUUID(), 'key', 0, { pollingIntervalMs: tooSmall })).rejects.toThrow(
        'pollingIntervalMs must be at least 1 millisecond',
      );
      await expect(client.readStream(randomUUID(), 'key', { pollingIntervalMs: tooSmall }).next()).rejects.toThrow(
        'pollingIntervalMs must be at least 1 millisecond',
      );
      await expect(client.readStreamOffset(randomUUID(), 'key', 0, { pollingIntervalMs: tooSmall })).rejects.toThrow(
        'pollingIntervalMs must be at least 1 millisecond',
      );
    } finally {
      await client.destroy();
    }
  });
});

// Tests the LISTEN/NOTIFY client, which a sharded database replaces with polling, and connections a router hides.
describeUnlessSharded('sysdb-notifications-lifecycle', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('late-client-error-after-shutdown', async () => {
    await DBOS.launch();
    const systemDatabase = sysDB();
    const client = systemDatabase.notificationsClient;
    expect(client).not.toBeNull();

    await DBOS.shutdown();

    // Shutdown disowns the client and disarms it, so its error handler can no longer run.
    expect(systemDatabase.notificationsClient).toBeNull();
    expect(client!.listenerCount('notification')).toBe(0);

    // A socket error arriving after shutdown must not release the client a second time or reconnect.
    expect(() => client!.emit('error', new Error('synthetic late server error'))).not.toThrow();
    expect(systemDatabase.reconnectTimeout).toBeNull();
  });

  test('reconnects-after-error-but-not-after-shutdown', async () => {
    await DBOS.launch();
    const systemDatabase = sysDB();
    const client = systemDatabase.notificationsClient;
    expect(client).not.toBeNull();

    // A transient error retires the client, and notifications recover on a fresh one.
    client!.emit('error', new Error('synthetic transient error'));
    expect(systemDatabase.notificationsClient).toBeNull();
    // Ample budget: reconnect takes the 1s retry delay plus setup, which includes a 3s self-test timeout.
    for (let i = 0; i < 100 && systemDatabase.notificationsClient === null; i++) {
      await sleepms(100);
    }
    expect(systemDatabase.notificationsClient).not.toBeNull();
    expect(systemDatabase.notificationsClient).not.toBe(client);
    expect(systemDatabase.notificationsClient!.listenerCount('notification')).toBe(1);

    // Fail the new client so a reconnect is pending, then shut down before it fires.
    systemDatabase.notificationsClient!.emit('error', new Error('synthetic connection error'));
    await DBOS.shutdown();

    expect(systemDatabase.reconnectTimeout).toBeNull();
    await sleepms(1500);
    expect(systemDatabase.notificationsClient).toBeNull();
    expect(systemDatabase.reconnectTimeout).toBeNull();
  });

  test('late-client-error-after-shutdown-on-a-caller-pool', async () => {
    // The caller-pool twin of the test above. Shutdown releases the notifications client back to a pool
    // DBOS never gave an 'error' listener, so a late teardown error has to die on the client.
    const pool = new Pool({ connectionString: config.systemDatabaseUrl });
    try {
      // Deliberately no pool.on('error'): this is the bare pool a caller hands over.
      DBOS.setConfig({ ...config, systemDatabasePool: pool });
      await DBOS.launch();
      // Guards the premise twice over: this really is running on the caller's pool, and a caller pool
      // gets notifications too, since useListenNotify defaults on.
      expect(sysDB().pool).toBe(pool);
      const client = sysDB().notificationsClient;
      expect(client).not.toBeNull();

      await DBOS.shutdown();

      expect(() => client!.emit('error', new Error('synthetic late server error'))).not.toThrow();
      expect((await pool.query('SELECT 1')).rowCount).toBe(1);
    } finally {
      // Shut down before ending the pool: while DBOS is up it holds the notifications client checked
      // out, and pool.end() waits on that if an assertion above threw before the shutdown.
      await DBOS.shutdown();
      DBOS.setConfig(config);
      // The assertions above are done, so the teardown can guard the pool this test left without a handler.
      await endTestPool(pool);
    }
  });

  test('connection-death-while-dbos-holds-it-on-a-caller-pool', async () => {
    const appName = `dbos_borrowed_${randomUUID().slice(0, 8)}`;
    // max 1, so the only backend under this name is the one DBOS is holding: killing by name cannot
    // also take out an idle connection, whose error is the caller's to handle and not what this covers.
    const pool = new Pool({ connectionString: config.systemDatabaseUrl, application_name: appName, max: 1 });
    const killer = new Client({ connectionString: config.systemDatabaseUrl });
    // The listener a caller is told to attach. It covers idle connections and by construction cannot
    // cover one DBOS has checked out, which is the window this test exercises.
    pool.on('error', () => {});

    const uncaught: Error[] = [];
    const onUncaught = (e: Error) => uncaught.push(e);
    process.on('uncaughtException', onUncaught);

    try {
      await killer.connect();
      const client = await DBOSClient.create({
        systemDatabaseUrl: config.systemDatabaseUrl!,
        systemDatabasePool: pool,
      });
      const queueName = `borrowed-client-queue-${appName}`;
      try {
        await client.registerQueue(queueName);
        // Fires while the enqueue still holds its connection, so the backend dies underneath DBOS.
        setDebugTrigger(DEBUG_TRIGGER_INITWF_COMMIT, {
          asyncCallback: async () => {
            clearDebugTriggers();
            await killer.query('SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1', [
              appName,
            ]);
            // Let the socket close land: an unguarded client would throw from its own 'error' emit.
            await sleepms(500);
          },
        });
        await client.enqueue<() => Promise<void>>({ workflowName: 'neverRuns', queueName });
      } finally {
        clearDebugTriggers();
        await client.destroy();
      }

      expect(uncaught).toEqual([]);
      // The caller's pool is still theirs to use after a connection died under DBOS.
      expect((await pool.query('SELECT 1')).rowCount).toBe(1);
    } finally {
      process.off('uncaughtException', onUncaught);
      await endTestPool(pool);
      await killer.end();
    }
  });
});
