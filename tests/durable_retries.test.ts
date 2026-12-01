import { randomUUID } from 'node:crypto';
import { Client } from 'pg';
import { DBOS, DBOSSerializer, StatusString } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import { DBOSUnserializableStepError, getDBOSErrorCode, UnserializableStepError } from '../src/error';
import { DBOSJSON, DBOSPortableJSON } from '../src/serialization';
import { retryDelaySeconds, validateStepConfig } from '../src/step';
import { generateDBOSTestConfig, reexecuteWorkflowById, setUpDBOSTestSysDb } from './helpers';

class RetryableError extends Error {}
class FatalError extends Error {}

const SLEEP = 'DBOS.sleep';

/** [step ID, name, failed] for each recorded step. */
async function journal(workflowID: string): Promise<Array<[number, string, boolean]>> {
  const steps = (await DBOS.listWorkflowSteps(workflowID)) ?? [];
  return steps.map((s) => [s.functionID, s.name, s.error !== null]);
}

async function withSysDb<R>(config: DBOSConfig, fn: (client: Client, schema: string) => Promise<R>): Promise<R> {
  const client = new Client({ connectionString: config.systemDatabaseUrl });
  await client.connect();
  try {
    return await fn(client, config.systemDatabaseSchemaName ?? 'dbos');
  } finally {
    await client.end();
  }
}

// ---- T1: checkpoint each attempt ----

let flakyCalls = 0;
const attemptsSeen: Array<[number | undefined, number | undefined, number | undefined]> = [];
const flaky = DBOS.registerStep(
  async () => {
    flakyCalls++;
    const status = DBOS.stepStatus;
    attemptsSeen.push([status?.stepID, status?.currentAttempt, status?.maxAttempts]);
    if (flakyCalls < 3) throw new RetryableError(`fail ${flakyCalls}`);
    return Promise.resolve('ok');
  },
  { name: 'flaky', durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 4 },
);

const afterStep = DBOS.registerStep(async () => Promise.resolve(DBOS.stepID!), { name: 'after' });

const checkpointWorkflow = DBOS.registerWorkflow(
  async () => {
    const out = await flaky();
    return [out, await afterStep()] as const;
  },
  { name: 'checkpointWorkflow' },
);

// ---- T2: a decorated durable step ----

class DurableSteps {
  static calls = 0;

  @DBOS.step({ name: 'decoratedFlaky', durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 })
  static async decoratedFlaky(): Promise<string> {
    DurableSteps.calls++;
    if (DurableSteps.calls < 2) throw new RetryableError('fail');
    return Promise.resolve('ok');
  }

  @DBOS.workflow()
  static async decoratedWorkflow(): Promise<string> {
    return await DurableSteps.decoratedFlaky();
  }
}

// ---- T3: exhausted ----

let brokenCalls = 0;
const broken = DBOS.registerStep(
  async (): Promise<void> => {
    brokenCalls++;
    return Promise.reject(new RetryableError(`fail ${brokenCalls}`));
  },
  { name: 'broken', durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 },
);

const exhaustedWorkflow = DBOS.registerWorkflow(
  async () => {
    try {
      await broken();
    } catch (e) {
      // A replayed error is revived as a plain Error, so check its code rather than its class.
      expect(getDBOSErrorCode(e as Error)).toBe(23);
      const errors = (e as { errors: Array<{ message: string }> }).errors;
      return [errors.map((err) => err.message), await afterStep()] as const;
    }
    throw new Error('expected DBOSMaxStepRetriesError');
  },
  { name: 'exhaustedWorkflow' },
);

// ---- T4: replay ignores shouldRetry ----

let predicateCalls = 0;
let retryFatal = false;
const predicateStep = DBOS.registerStep(
  async () => {
    predicateCalls++;
    if (predicateCalls === 1) throw new RetryableError('transient');
    if (predicateCalls === 2) throw new FatalError('fatal');
    return Promise.resolve('ok');
  },
  {
    name: 'predicateStep',
    durableRetries: true,
    retriesAllowed: true,
    intervalSeconds: 0,
    maxAttempts: 5,
    shouldRetry: (e) => retryFatal || !(e instanceof FatalError),
  },
);
const predicateWorkflow = DBOS.registerWorkflow(async () => predicateStep(), { name: 'predicateWorkflow' });

// ---- shouldRetry that throws (kept TS behavior) ----

let throwingPredicateCalls = 0;
const throwingPredicateStep = DBOS.registerStep(
  async (): Promise<void> => {
    throwingPredicateCalls++;
    return Promise.reject(new RetryableError('transient'));
  },
  {
    name: 'throwingPredicateStep',
    durableRetries: true,
    retriesAllowed: true,
    intervalSeconds: 0,
    maxAttempts: 3,
    shouldRetry: () => {
      throw new Error('predicate broke');
    },
  },
);
const throwingPredicateWorkflow = DBOS.registerWorkflow(async () => throwingPredicateStep(), {
  name: 'throwingPredicateWorkflow',
});

// ---- T5: backoff ----

let backoffCalls = 0;
const backoffStep = DBOS.registerStep(
  async () => {
    backoffCalls++;
    if (backoffCalls < 4) throw new RetryableError('fail');
    return Promise.resolve();
  },
  {
    name: 'backoffStep',
    durableRetries: true,
    retriesAllowed: true,
    intervalSeconds: 0.1,
    backoffRate: 2,
    maxIntervalSeconds: 0.2,
    maxAttempts: 4,
  },
);
const backoffWorkflow = DBOS.registerWorkflow(async () => backoffStep(), { name: 'backoffWorkflow' });

// ---- T6: concurrent step IDs ----

const concurrentCalls = { a: 0, b: 0 };
async function concurrentFlaky(key: 'a' | 'b', failures: number) {
  concurrentCalls[key]++;
  if (concurrentCalls[key] <= failures) throw new RetryableError(key);
  return Promise.resolve(key);
}
const durable3 = { durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 };
const stepA = DBOS.registerStep(async () => concurrentFlaky('a', 2), { name: 'stepA', ...durable3 });
const stepB = DBOS.registerStep(async () => concurrentFlaky('b', 0), { name: 'stepB', ...durable3 });
const concurrentWorkflow = DBOS.registerWorkflow(
  async () => {
    const results = await Promise.all([stepA(), stepB()]);
    return [results, await afterStep()] as const;
  },
  { name: 'concurrentWorkflow' },
);

// ---- T7: timeout per attempt ----

let slowCalls = 0;
const slowThenFast = DBOS.registerStep(
  async () => {
    slowCalls++;
    if (slowCalls === 1) {
      // Hang until the attempt's timeout fires.
      const signal = DBOS.stepStatus!.timeoutSignal!;
      await new Promise<void>((_, reject) => signal.addEventListener('abort', () => reject(signal.reason as Error)));
    }
    return 'ok';
  },
  {
    name: 'slowThenFast',
    durableRetries: true,
    retriesAllowed: true,
    intervalSeconds: 0,
    maxAttempts: 2,
    timeoutMS: 200,
  },
);
const timeoutWorkflow = DBOS.registerWorkflow(async () => slowThenFast(), { name: 'timeoutWorkflow' });

// ---- T8, T9: runStep and reservations ----

let runStepCalls = 0;
async function runStepFlaky() {
  runStepCalls++;
  if (runStepCalls < 2) throw new RetryableError('fail');
  return Promise.resolve('ok');
}
const runStepWorkflow = DBOS.registerWorkflow(
  async (maxAttempts: number) => {
    const options = {
      name: 'runStepFlaky',
      durableRetries: true,
      retriesAllowed: true,
      intervalSeconds: 0,
      maxAttempts,
    };
    const result = await DBOS.runStep(runStepFlaky, options);
    const reservation = DBOS.reserveStep();
    await expect(reservation.run(runStepFlaky, options)).rejects.toThrow(/durableRetries/);
    return [result, reservation.stepID] as const;
  },
  { name: 'runStepWorkflow' },
);

// ---- T11: runStep validates before the body runs ----

let unvalidatedCalls = 0;
const runStepInvalidWorkflow = DBOS.registerWorkflow(
  async (retriesAllowed: boolean | undefined) => {
    await DBOS.runStep(
      async () => {
        unvalidatedCalls++;
        return Promise.resolve();
      },
      { name: 'invalid', durableRetries: true, retriesAllowed },
    );
  },
  { name: 'runStepInvalidWorkflow' },
);

// ---- T14: undecodable recorded error ----

let undecodableCalls = 0;
const undecodableStep = DBOS.registerStep(
  async () => {
    undecodableCalls++;
    if (undecodableCalls === 1) throw new RetryableError('transient');
    return Promise.resolve('ok');
  },
  { name: 'undecodableStep', ...durable3 },
);
const undecodableWorkflow = DBOS.registerWorkflow(async () => undecodableStep(), { name: 'undecodableWorkflow' });

// ---- Cancellation during the backoff wait (kept TS behavior) ----

let cancelCalls = 0;
const cancelStep = DBOS.registerStep(
  async () => {
    cancelCalls++;
    if (cancelCalls === 1) throw new RetryableError('transient');
    return Promise.resolve('ok');
  },
  { name: 'cancelStep', durableRetries: true, retriesAllowed: true, intervalSeconds: 2, maxAttempts: 3 },
);
const cancelWorkflow = DBOS.registerWorkflow(async () => cancelStep(), { name: 'cancelWorkflow' });

// ---- The replay-side wait, and a recorded sleep row without an end time ----

const replayWaitStarts: number[] = [];
const replayWaitStep = DBOS.registerStep(
  async () => {
    replayWaitStarts.push(Date.now());
    if (replayWaitStarts.length === 1) throw new RetryableError('transient');
    return Promise.resolve('ok');
  },
  { name: 'replayWaitStep', durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 2 },
);
const replayWaitWorkflow = DBOS.registerWorkflow(async () => replayWaitStep(), { name: 'replayWaitWorkflow' });

// ---- The over-cap interval warning ----

let overCapCalls = 0;
const overCapStep = DBOS.registerStep(
  async () => {
    overCapCalls++;
    if (overCapCalls < 3) throw new RetryableError('transient');
    return Promise.resolve('ok');
  },
  // A zero cap: retry without waiting.
  {
    name: 'overCapStep',
    durableRetries: true,
    retriesAllowed: true,
    intervalSeconds: 2,
    maxIntervalSeconds: 0,
    maxAttempts: 3,
  },
);
const overCapWorkflow = DBOS.registerWorkflow(async () => overCapStep(), { name: 'overCapWorkflow' });

// ---- A delay past the float range with no cap ----

let unschedulableCalls = 0;
const unschedulableWorkflow = DBOS.registerWorkflow(
  async (durableRetries: boolean) => {
    await DBOS.runStep(
      async () => {
        unschedulableCalls++;
        return Promise.reject(new RetryableError('down'));
      },
      {
        name: 'unschedulable',
        durableRetries,
        retriesAllowed: true,
        intervalSeconds: 0.01,
        backoffRate: Infinity,
        maxIntervalSeconds: Infinity,
        maxAttempts: 3,
      },
    );
  },
  { name: 'unschedulableWorkflow' },
);

describe('retry-delay', () => {
  test('saturates-and-never-goes-negative', () => {
    expect(retryDelaySeconds(1, 2, 5, 0)).toBe(1);
    expect(retryDelaySeconds(1, 10, 5, 2)).toBe(5);
    expect(retryDelaySeconds(1, 10, Infinity, 2)).toBe(100);
    expect(retryDelaySeconds(3, 2, 0, 0)).toBe(0);
    // Past the float range: the cap for a positive interval, 0 otherwise.
    expect(retryDelaySeconds(1, 2, 5, 2000)).toBe(5);
    expect(retryDelaySeconds(0, 2, 5, 2000)).toBe(0);
    expect(retryDelaySeconds(-1, 2, 5, 2000)).toBe(0);
    expect(retryDelaySeconds(-1, 2, 5, 1)).toBe(0);
  });
});

describe('durable-retries', () => {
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

  test('checkpoint-each-attempt', async () => {
    flakyCalls = 0;
    attemptsSeen.length = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => checkpointWorkflow())).resolves.toEqual(['ok', 7]);
    expect(flakyCalls).toBe(3);
    // Each attempt runs at its own step ID; currentAttempt is 1-based.
    expect(attemptsSeen).toEqual([
      [0, 1, 4],
      [2, 2, 4],
      [4, 3, 4],
    ]);
    expect(await journal(wfid)).toEqual([
      [0, 'flaky', true],
      [1, SLEEP, false],
      [2, 'flaky', true],
      [3, SLEEP, false],
      [4, 'flaky', false],
      [7, 'after', false],
    ]);

    // Replay runs no attempt again.
    await expect((await reexecuteWorkflowById(wfid)).getResult()).resolves.toEqual(['ok', 7]);
    expect(flakyCalls).toBe(3);

    // A crash after the second attempt's retry was recorded resumes at the third attempt.
    await withSysDb(config, (client, schema) =>
      client.query(`DELETE FROM "${schema}".operation_outputs WHERE workflow_uuid = $1 AND function_id >= 4`, [wfid]),
    );
    await expect((await reexecuteWorkflowById(wfid)).getResult()).resolves.toEqual(['ok', 7]);
    expect(flakyCalls).toBe(4);

    // Outside a workflow the step is a plain call: one attempt, the raw error.
    flakyCalls = 0;
    await expect(flaky()).rejects.toThrow(RetryableError);
    expect(flakyCalls).toBe(1);
  });

  test('decorated-step', async () => {
    DurableSteps.calls = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => DurableSteps.decoratedWorkflow())).resolves.toBe('ok');
    expect(DurableSteps.calls).toBe(2);
    expect(await journal(wfid)).toEqual([
      [0, 'decoratedFlaky', true],
      [1, SLEEP, false],
      [2, 'decoratedFlaky', false],
    ]);
    await expect((await reexecuteWorkflowById(wfid)).getResult()).resolves.toBe('ok');
    expect(DurableSteps.calls).toBe(2);
  });

  test('exhausted', async () => {
    brokenCalls = 0;
    const wfid = randomUUID();
    const expected = [['fail 1', 'fail 2', 'fail 3'], 5];
    await expect(DBOS.withNextWorkflowID(wfid, () => exhaustedWorkflow())).resolves.toEqual(expected);
    expect(brokenCalls).toBe(3);
    const steps = (await DBOS.listWorkflowSteps(wfid))!;
    expect(steps.map((s) => s.functionID)).toEqual([0, 1, 2, 3, 4, 5]);
    expect(steps[4].error?.message).toContain('has exceeded its maximum of 3 retries');

    await expect((await reexecuteWorkflowById(wfid)).getResult()).resolves.toEqual(expected);
    expect(brokenCalls).toBe(3);
  });

  test('replay-ignores-should-retry', async () => {
    predicateCalls = 0;
    retryFatal = false;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => predicateWorkflow())).rejects.toThrow('fatal');
    expect(predicateCalls).toBe(2);
    expect(await journal(wfid)).toEqual([
      [0, 'predicateStep', true],
      [1, SLEEP, false],
      [2, 'predicateStep', true],
    ]);

    // The recorded history, not the predicate, decides on replay.
    retryFatal = true;
    await expect((await reexecuteWorkflowById(wfid)).getResult()).rejects.toThrow('fatal');
    expect(predicateCalls).toBe(2);
  });

  test('throwing-should-retry-is-recorded', async () => {
    throwingPredicateCalls = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => throwingPredicateWorkflow())).rejects.toThrow('predicate broke');
    expect(throwingPredicateCalls).toBe(1);
    const steps = (await DBOS.listWorkflowSteps(wfid))!;
    expect(steps.map((s) => [s.functionID, s.error?.message])).toEqual([[0, 'predicate broke']]);
    await expect((await reexecuteWorkflowById(wfid)).getResult()).rejects.toThrow('predicate broke');
    expect(throwingPredicateCalls).toBe(1);
  });

  test('backoff', async () => {
    backoffCalls = 0;
    const wfid = randomUUID();
    const started = Date.now();
    await DBOS.withNextWorkflowID(wfid, () => backoffWorkflow());
    // The loop really waits: 100 + 200 + 200 ms, less a little timer and clock slack.
    expect(Date.now() - started).toBeGreaterThanOrEqual(480);
    const sleeps = (await DBOS.listWorkflowSteps(wfid))!.filter((s) => [1, 3, 5].includes(s.functionID));
    expect(sleeps.map((s) => s.name)).toEqual([SLEEP, SLEEP, SLEEP]);
    // The third backoff (400ms) is capped at 200ms.
    expect(sleeps.map((s) => s.completedAtEpochMs! - s.startedAtEpochMs!)).toEqual([100, 200, 200]);
    // The sleep row holds its end time, in epoch ms.
    expect(sleeps.map((s) => s.output)).toEqual(sleeps.map((s) => s.completedAtEpochMs));
  });

  test('concurrent-step-ids', async () => {
    concurrentCalls.a = 0;
    concurrentCalls.b = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => concurrentWorkflow())).resolves.toEqual([['a', 'b'], 10]);
    // Each step owns a fixed block, however many attempts it needs.
    expect(await journal(wfid)).toEqual([
      [0, 'stepA', true],
      [1, SLEEP, false],
      [2, 'stepA', true],
      [3, SLEEP, false],
      [4, 'stepA', false],
      [5, 'stepB', false],
      [10, 'after', false],
    ]);
  });

  test('timeout-per-attempt', async () => {
    slowCalls = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => timeoutWorkflow())).resolves.toBe('ok');
    const steps = (await DBOS.listWorkflowSteps(wfid))!;
    expect(steps.map((s) => s.functionID)).toEqual([0, 1, 2]);
    expect(steps[0].error?.message).toBe('Step slowThenFast timed out after 200ms');
    expect(getDBOSErrorCode(steps[0].error!)).toBe(31);
    expect(steps[2].output).toBe('ok');
  });

  test('run-step', async () => {
    runStepCalls = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => runStepWorkflow(3))).resolves.toEqual(['ok', 5]);
    expect(runStepCalls).toBe(2);
    expect((await journal(wfid)).map((s) => s[0])).toEqual([0, 1, 2]);
  });

  test('run-step-two-attempts', async () => {
    runStepCalls = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => runStepWorkflow(2))).resolves.toEqual(['ok', 3]);
    expect((await journal(wfid)).map((s) => s[0])).toEqual([0, 1, 2]);
  });

  test('need-an-attempt', async () => {
    expect(() =>
      DBOS.registerStep(async () => Promise.resolve(), {
        name: 'never',
        durableRetries: true,
        retriesAllowed: true,
        maxAttempts: 0,
      }),
    ).toThrow(/at least one attempt/);

    // At class definition (registration requires DBOS to not be launched)
    await DBOS.shutdown();
    expect(() => {
      class ZeroAttemptsClass {
        @DBOS.step({ name: 'zeroAttempts', durableRetries: true, retriesAllowed: true, maxAttempts: 0 })
        static async zeroAttempts() {
          return Promise.resolve();
        }
      }
      void ZeroAttemptsClass;
    }).toThrow(/at least one attempt/);
    await DBOS.launch();
  });

  test.each([undefined, false])('require-retries-allowed (%s)', async (retriesAllowed) => {
    expect(() =>
      DBOS.registerStep(async () => Promise.resolve(), {
        name: 'registered',
        durableRetries: true,
        retriesAllowed,
      }),
    ).toThrow(/retriesAllowed: true/);

    // At class definition (registration requires DBOS to not be launched)
    await DBOS.shutdown();
    expect(() => {
      if (retriesAllowed === undefined) {
        class RetriesUnsetClass {
          @DBOS.step({ name: 'retriesUnset', durableRetries: true })
          static async retriesUnset() {
            return Promise.resolve();
          }
        }
        void RetriesUnsetClass;
      } else {
        class RetriesFalseClass {
          @DBOS.step({ name: 'retriesFalse', durableRetries: true, retriesAllowed })
          static async retriesFalse() {
            return Promise.resolve();
          }
        }
        void RetriesFalseClass;
      }
    }).toThrow(/retriesAllowed: true/);
    await DBOS.launch();

    unvalidatedCalls = 0;
    await expect(runStepInvalidWorkflow(retriesAllowed)).rejects.toThrow(/retriesAllowed: true/);
    expect(unvalidatedCalls).toBe(0);
  });

  test('invalid-max-interval-seconds', () => {
    // 0 is no wait, Infinity no cap.
    for (const maxIntervalSeconds of [0, 0.5, Infinity]) {
      expect(() => validateStepConfig({ retriesAllowed: true, maxIntervalSeconds }, 'goodInterval')).not.toThrow();
    }
    for (const maxIntervalSeconds of [-1, -Infinity, NaN]) {
      expect(() =>
        DBOS.registerStep(async () => Promise.resolve(), {
          name: 'badInterval',
          retriesAllowed: true,
          maxIntervalSeconds,
        }),
      ).toThrow(/Invalid maxIntervalSeconds/);
    }
  });

  test('undecodable-recorded-error', async () => {
    undecodableCalls = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => undecodableWorkflow())).resolves.toBe('ok');

    // A recorded error that no longer decodes, as after its serializer changed.
    await withSysDb(config, (client, schema) =>
      client.query(`UPDATE "${schema}".operation_outputs SET error = $2 WHERE workflow_uuid = $1 AND function_id = 0`, [
        wfid,
        JSON.stringify({ message: 'written by another serializer' }),
      ]),
    );
    const replay = (await reexecuteWorkflowById(wfid)).getResult();
    await expect(replay).rejects.toThrow(/attempt 1 of 3 has a recorded error that can no longer be deserialized/);
    await expect(replay).rejects.toMatchObject({ name: 'DBOSUnserializableStepError', dbosErrorCode: 44 });
    expect(undecodableCalls).toBe(2);
  });

  test('replay-waits-for-recorded-end-time', async () => {
    replayWaitStarts.length = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => replayWaitWorkflow())).resolves.toBe('ok');
    expect(replayWaitStarts.length).toBe(2);

    // A crash during a backoff that ends in the future: recovery waits it out before the next attempt.
    const endTimeMs = Date.now() + 1000;
    await withSysDb(config, async (client, schema) => {
      await client.query(
        `UPDATE "${schema}".operation_outputs SET output = $2 WHERE workflow_uuid = $1 AND function_id = 1`,
        [wfid, DBOSPortableJSON.stringify(endTimeMs)],
      );
      await client.query(`DELETE FROM "${schema}".operation_outputs WHERE workflow_uuid = $1 AND function_id >= 2`, [
        wfid,
      ]);
    });
    await expect((await reexecuteWorkflowById(wfid)).getResult()).resolves.toBe('ok');
    expect(replayWaitStarts.length).toBe(3);
    expect(replayWaitStarts[2]).toBeGreaterThanOrEqual(endTimeMs);
  });

  test.each(['null', '"soon"', '{}'])('recorded-sleep-without-end-time (%s)', async (output) => {
    replayWaitStarts.length = 0;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => replayWaitWorkflow())).resolves.toBe('ok');
    await withSysDb(config, (client, schema) =>
      client.query(
        `UPDATE "${schema}".operation_outputs SET output = $2 WHERE workflow_uuid = $1 AND function_id = 1`,
        [wfid, output],
      ),
    );
    await expect((await reexecuteWorkflowById(wfid)).getResult()).rejects.toThrow(
      `Step replayWaitStep (step ID 1) has a recorded backoff sleep with no valid end time: ${output}`,
    );
    expect(replayWaitStarts.length).toBe(2);
  });

  test('over-cap-interval-warns-once', async () => {
    overCapCalls = 0;
    const warn = jest.spyOn(DBOSExecutor.globalInstance!.logger, 'warn');
    try {
      const started = Date.now();
      await expect(overCapWorkflow()).resolves.toBe('ok');
      // A zero cap retries without waiting out the 2s interval.
      expect(Date.now() - started).toBeLessThan(1500);
      expect(overCapCalls).toBe(3);
      const capWarnings = warn.mock.calls.filter(([entry]) =>
        String(entry).includes('Step config interval exceeds maximum allowed interval, capped to 0 seconds'),
      );
      expect(capWarnings.length).toBe(1);
    } finally {
      warn.mockRestore();
    }
  });

  test.each([true, false])('unschedulable-delay-fails (durable %s)', async (durableRetries) => {
    unschedulableCalls = 0;
    const wfid = randomUUID();
    // The second delay is infinite: no cap, and a backoff past the float range.
    await expect(DBOS.withNextWorkflowID(wfid, () => unschedulableWorkflow(durableRetries))).rejects.toThrow(
      'Step unschedulable cannot schedule a retry delay of Infinity seconds',
    );
    expect(unschedulableCalls).toBe(2);
    // Raised unrecorded: only the first, retried attempt is checkpointed.
    expect(await journal(wfid)).toEqual(
      durableRetries
        ? [
            [0, 'unschedulable', true],
            [1, SLEEP, false],
          ]
        : [],
    );
  });

  test('cancel-during-backoff', async () => {
    cancelCalls = 0;
    const wfid = randomUUID();
    const handle = await DBOS.startWorkflow(cancelWorkflow, { workflowID: wfid })();
    // Wait until the first attempt failed and its two-second backoff began.
    for (let i = 0; i < 100 && (await journal(wfid)).length < 2; i++) await new Promise((r) => setTimeout(r, 20));
    expect(await journal(wfid)).toEqual([
      [0, 'cancelStep', true],
      [1, SLEEP, false],
    ]);
    await DBOS.cancelWorkflow(wfid);
    await expect(handle.getResult()).rejects.toThrow(/cancelled/);
    expect(cancelCalls).toBe(1);
    expect((await handle.getStatus())?.status).toBe(StatusString.CANCELLED);
  });
});

// ---- T13: errors that cannot be checkpointed ----

const UNSTRINGIFIABLE = '__durable_retries_unstringifiable__';
const UNPARSEABLE = '__durable_retries_unparseable__';

/** Serializes like the default, but refuses to write one marker and to read back another. */
const fragileSerializer: DBOSSerializer = {
  name: () => 'durable_retries_fragile',
  stringify: (value: unknown) => {
    const text = DBOSJSON.stringify(value);
    if (text.includes(UNSTRINGIFIABLE)) throw new TypeError('refuses to serialize this value');
    return text;
  },
  parse: (text: string | null | undefined) => {
    if (text?.includes(UNPARSEABLE)) throw new TypeError('refuses to deserialize this value');
    return DBOSJSON.parse(text);
  },
};

/** Cannot be serialized. */
class UnstringifiableError extends Error {
  readonly marker = UNSTRINGIFIABLE;
}
/** Serializes, but cannot be deserialized. */
class UnparseableError extends Error {
  readonly marker = UNPARSEABLE;
}

let unserializableCalls = 0;
let unserializableKind: 'stringify' | 'parse' = 'stringify';
let thrown: Error | undefined = undefined;
function unserializableBody() {
  unserializableCalls++;
  if (unserializableCalls === 1) {
    thrown = unserializableKind === 'stringify' ? new UnstringifiableError('bad') : new UnparseableError('bad');
    throw thrown;
  }
  return Promise.resolve('ok');
}
const unserializableSteps: Record<number, () => Promise<string>> = {
  1: DBOS.registerStep(async () => unserializableBody(), { name: 'unserializable1', ...durable3, maxAttempts: 1 }),
  3: DBOS.registerStep(async () => unserializableBody(), { name: 'unserializable3', ...durable3 }),
};
const unserializableWorkflow = DBOS.registerWorkflow(
  async (maxAttempts: number) => unserializableSteps[maxAttempts](),
  { name: 'unserializableWorkflow' },
);

describe('durable-retries-unserializable', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = { ...generateDBOSTestConfig(), serializer: fragileSerializer };
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await DBOS.launch();
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test.each([
    ['stringify', 1],
    ['stringify', 3],
    ['parse', 1],
    ['parse', 3],
  ] as const)('unserializable-error-fails-fast (%s, %d attempts)', async (kind, maxAttempts) => {
    unserializableCalls = 0;
    unserializableKind = kind;
    thrown = undefined;
    const wfid = randomUUID();
    // The error names the step, the attempt, and the offending error's class.
    const expected = {
      name: 'DBOSUnserializableStepError',
      dbosErrorCode: UnserializableStepError,
      message: expect.stringMatching(
        new RegExp(
          `^Step unserializable${maxAttempts} \\(step ID 0\\) attempt 1 of ${maxAttempts} threw ` +
            `${kind === 'stringify' ? 'UnstringifiableError' : 'UnparseableError'}: bad, which cannot be checkpointed`,
        ),
      ) as unknown,
    };

    // The live error escapes the workflow, which records it as its own outcome.
    const live: unknown = await DBOS.withNextWorkflowID(wfid, () => unserializableWorkflow(maxAttempts)).catch(
      (e: unknown) => e,
    );
    expect(live).toBeInstanceOf(DBOSUnserializableStepError);
    expect(live).toMatchObject(expected);
    // The offending error stays on the live error, off its serialized form.
    expect((live as DBOSUnserializableStepError).culprit).toBe(thrown);
    expect(thrown).toBeInstanceOf(kind === 'stringify' ? UnstringifiableError : UnparseableError);
    expect((live as Error).cause).toBeUndefined();
    expect(unserializableCalls).toBe(1);

    const handle = DBOS.retrieveWorkflow(wfid);
    expect((await handle.getStatus())?.status).toBe(StatusString.ERROR);
    await expect(handle.getResult()).rejects.toMatchObject(expected);
    const steps = (await DBOS.listWorkflowSteps(wfid))!;
    expect(steps.map((s) => s.functionID)).toEqual([0]);
    expect(steps[0].error).toMatchObject(expected);

    // Replay raises the recorded error without running the step again.
    await expect((await reexecuteWorkflowById(wfid)).getResult()).rejects.toMatchObject(expected);
    expect(unserializableCalls).toBe(1);
  });
});

// ---- Attempt errors in the portable format ----

let portableCalls = 0;
let portableFailures = 1;
const portableStep = DBOS.registerStep(
  async () => {
    portableCalls++;
    if (portableCalls <= portableFailures) throw new RetryableError(`fail ${portableCalls}`);
    return Promise.resolve('ok');
  },
  { name: 'portableStep', durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 2 },
);
const portableWorkflow = DBOS.registerWorkflow(async () => portableStep(), { name: 'portableWorkflow' });

describe('durable-retries-portable', () => {
  beforeAll(async () => {
    const config = { ...generateDBOSTestConfig(), serializer: DBOSPortableJSON };
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await DBOS.launch();
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('portable-attempt-error-is-retried-and-replayed', async () => {
    portableCalls = 0;
    portableFailures = 1;
    const wfid = randomUUID();
    await expect(DBOS.withNextWorkflowID(wfid, () => portableWorkflow())).resolves.toBe('ok');
    expect(portableCalls).toBe(2);
    expect(await journal(wfid)).toEqual([
      [0, 'portableStep', true],
      [1, SLEEP, false],
      [2, 'portableStep', false],
    ]);
    const steps = (await DBOS.listWorkflowSteps(wfid))!;
    expect(steps[0].error?.message).toContain('fail 1');

    // Replay decodes the portable attempt error as retried, and runs nothing.
    await expect((await reexecuteWorkflowById(wfid)).getResult()).resolves.toBe('ok');
    expect(portableCalls).toBe(2);
  });

  test('portable-final-error-is-replayed', async () => {
    portableCalls = 0;
    portableFailures = 2;
    const wfid = randomUUID();
    const exhausted = /Step portableStep has exceeded its maximum of 2 retries/;
    await expect(DBOS.withNextWorkflowID(wfid, () => portableWorkflow())).rejects.toThrow(exhausted);
    expect(portableCalls).toBe(2);
    expect((await journal(wfid)).map((s) => s[0])).toEqual([0, 1, 2]);

    await expect((await reexecuteWorkflowById(wfid)).getResult()).rejects.toThrow(exhausted);
    expect(portableCalls).toBe(2);
  });
});
