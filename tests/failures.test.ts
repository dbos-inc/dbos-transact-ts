import { DBOS, ConfiguredInstance, StepConfig } from '../src/';
import { generateDBOSTestConfig, reexecuteWorkflowById, setUpDBOSTestSysDb } from './helpers';
import { randomUUID } from 'node:crypto';
import { StatusString } from '../src/workflow';
import {
  DBOSError,
  DBOSMaxStepRetriesError,
  DBOSWorkflowCancelledError,
  DBOSNotRegisteredError,
  getDBOSErrorCode,
  UnexpectedStep,
} from '../src/error';
import { DBOSConfig } from '../src/dbos-executor';
import * as utils from '../src/utils';

describe('failures-tests', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await DBOS.launch();
    FailureTestClass.cnt = 0;
    FailureTestClass.success = '';
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('dbos-error', async () => {
    const wfUUID1 = randomUUID();
    await DBOS.withNextWorkflowID(
      wfUUID1,
      async () =>
        await expect(FailureTestClass.testStepWorkflow(11)).rejects.toThrow(
          new DBOSError('test dbos error with code.', 11),
        ),
    );

    const retrievedHandle = DBOS.retrieveWorkflow<string>(wfUUID1);
    expect(retrievedHandle).not.toBeNull();
    await expect(retrievedHandle.getStatus()).resolves.toMatchObject({
      status: StatusString.ERROR,
    });
    // A recorded error comes back deserialized as a plain Error carrying the original fields.
    await expect(retrievedHandle.getResult()).rejects.toMatchObject({
      message: 'test dbos error with code.',
      dbosErrorCode: 11,
    });

    // Outside a workflow a step is a plain call, so the error arrives unwrapped and nothing is recorded.
    await expect(FailureTestClass.testStep()).rejects.toThrow(new DBOSError('test dbos error without code.'));
  });

  test('failing-step', async () => {
    let startTime = performance.now();
    await expect(FailureTestClass.testFailStepWorkflow()).resolves.toBe(2);
    expect(performance.now() - startTime).toBeGreaterThanOrEqual(950);

    startTime = performance.now();
    try {
      await FailureTestClass.testFailStepWorkflow();
      expect(true).toBe(false); // An exception should be thrown first
    } catch (error) {
      const e = error as DBOSMaxStepRetriesError;
      expect(e.message).toContain('Step testFailStep has exceeded its maximum of 2 retries.');
      expect(e.errors.length).toBe(2);
      expect(e.errors[0].message).toBe('bad number');
      expect(e.errors[1].message).toBe('bad number');
    }
    expect(performance.now() - startTime).toBeGreaterThanOrEqual(950);

    // A workflow hosts the step, so its retry policy and step context apply.
    FailureTestClass.cnt = 0;
    FailureTestClass.sawStepContext = false;
    await expect(FailureTestClass.alwaysFailsStepWorkflow()).rejects.toThrow(DBOSMaxStepRetriesError);
    expect(FailureTestClass.cnt).toBe(3);
    expect(FailureTestClass.sawStepContext).toBe(true);

    // Called outside a workflow the same step is an ordinary function call: one attempt, raw error.
    FailureTestClass.cnt = 0;
    FailureTestClass.sawStepContext = true;
    await expect(FailureTestClass.alwaysFailsStep()).rejects.toThrow(new Error('always fails'));
    expect(FailureTestClass.cnt).toBe(1);
    expect(FailureTestClass.sawStepContext).toBe(false);
  });

  test('nonretry-step', async () => {
    const workflowUUID = randomUUID();

    // Should throw an error.
    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testNoRetryWF()).rejects.toThrow(new Error('failed no retry'));
    });
    expect(FailureTestClass.cnt).toBe(1);

    // If we retry again, we should get the same error, but numRun should still be 1 (OAOO).
    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testNoRetryWF()).rejects.toThrow(new Error('failed no retry'));
    });
    expect(FailureTestClass.cnt).toBe(1);
  });

  test('shouldRetry-false-stops-retried-runStep', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testShouldRetryFalseRunStep()).rejects.toThrow('permanent');
    });
    expect(FailureTestClass.cnt).toBe(1);

    const steps = (await DBOS.listWorkflowSteps(workflowUUID))!;
    expect(steps.length).toBe(1);
    expect(steps[0].name).toBe('should-retry-false-run-step');
    expect(steps[0].output).toBeNull();
    expect(steps[0].error).not.toBeNull();
    expect(steps[0].error!.message).toBe('permanent');

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      try {
        await FailureTestClass.testShouldRetryFalseRunStep();
        expect(true).toBe(false); // An exception should be thrown first
      } catch (error) {
        const e = error as Error;
        expect(e.message).toBe('permanent');
      }
    });
    expect(FailureTestClass.cnt).toBe(1);
  });

  test('shouldRetry-false-stops-retried-decorated-step', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testShouldRetryFalseDecoratedStepWorkflow()).rejects.toThrow('decorated permanent');
    });
    expect(FailureTestClass.cnt).toBe(1);

    const steps = (await DBOS.listWorkflowSteps(workflowUUID))!;
    expect(steps.length).toBe(1);
    expect(steps[0].name).toBe('testShouldRetryFalseDecoratedStep');
    expect(steps[0].error).not.toBeNull();
    expect(steps[0].error!.message).toBe('decorated permanent');
  });

  test('ordinary-error-exhausts-retried-runStep', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      try {
        await FailureTestClass.testOrdinaryRetriedRunStep();
        expect(true).toBe(false); // An exception should be thrown first
      } catch (error) {
        const e = error as DBOSMaxStepRetriesError;
        expect(e).toBeInstanceOf(DBOSMaxStepRetriesError);
        expect(e.message).toContain('Step ordinary-retried-run-step has exceeded its maximum of 3 retries.');
        expect(e.errors.length).toBe(3);
        expect(e.errors.every((err) => err.message === 'temporary')).toBe(true);
      }
    });
    expect(FailureTestClass.cnt).toBe(3);
  });

  test('shouldRetry-true-retries-until-success', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testShouldRetryTrueRunStep()).resolves.toBe(3);
    });
    expect(FailureTestClass.cnt).toBe(3);
  });

  test('async-shouldRetry-false-stops-retried-runStep', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testAsyncShouldRetryFalseRunStep()).rejects.toThrow('async permanent');
    });
    expect(FailureTestClass.cnt).toBe(1);

    const steps = (await DBOS.listWorkflowSteps(workflowUUID))!;
    expect(steps.length).toBe(1);
    expect(steps[0].error).not.toBeNull();
    expect(steps[0].error!.message).toBe('async permanent');
  });

  test('shouldRetry-throwing-error-is-recorded-and-propagated', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testThrowingShouldRetryRunStep()).rejects.toThrow('predicate failed');
    });
    expect(FailureTestClass.cnt).toBe(1);

    const steps = (await DBOS.listWorkflowSteps(workflowUUID))!;
    expect(steps.length).toBe(1);
    expect(steps[0].error).not.toBeNull();
    expect(steps[0].error!.message).toBe('predicate failed');
  });

  test('shouldRetry-rejecting-error-is-recorded-and-propagated', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testRejectingShouldRetryRunStep()).rejects.toThrow('predicate rejected');
    });
    expect(FailureTestClass.cnt).toBe(1);

    const steps = (await DBOS.listWorkflowSteps(workflowUUID))!;
    expect(steps.length).toBe(1);
    expect(steps[0].error).not.toBeNull();
    expect(steps[0].error!.message).toBe('predicate rejected');
  });

  test('shouldRetry-is-ignored-when-retries-not-allowed', async () => {
    const workflowUUID = randomUUID();

    await DBOS.withNextWorkflowID(workflowUUID, async () => {
      await expect(FailureTestClass.testShouldRetryWithoutRetriesRunStep()).rejects.toThrow('no retries');
    });
    expect(FailureTestClass.cnt).toBe(1);
    expect(FailureTestClass.success).toBe('');
  });

  test('long-retry-delay-waits-in-chunks', async () => {
    // A timer holds at most sleepConfig.maxTimeoutMS; shrink it so a 300ms delay needs several chunks.
    const savedMaxTimeoutMS = utils.sleepConfig.maxTimeoutMS;
    utils.sleepConfig.maxTimeoutMS = 50;
    const chunks: number[] = [];
    const realSleepms = utils.sleepms;
    const spy = jest.spyOn(utils, 'sleepms').mockImplementation((ms: number) => {
      if (new Error().stack?.includes('callStepFunctionAt')) chunks.push(ms);
      return realSleepms(ms);
    });
    try {
      chunkedCalls = 0;
      const started = performance.now();
      await expect(chunkedWaitWorkflow()).resolves.toBe(2);
      // The loop waits the whole delay, less a little timer and clock slack, one chunk at a time.
      expect(performance.now() - started).toBeGreaterThanOrEqual(280);
      expect(chunks).toEqual([50, 50, 50, 50, 50, 50]);
    } finally {
      spy.mockRestore();
      utils.sleepConfig.maxTimeoutMS = savedMaxTimeoutMS;
    }
  });

  test('step-max-interval-seconds', async () => {
    // Record only the step retry loop's sleeps, without waiting them out.
    const sleeps: number[] = [];
    const realSleepms = utils.sleepms;
    const spy = jest.spyOn(utils, 'sleepms').mockImplementation((ms: number) => {
      if (new Error().stack?.includes('callStepFunctionAt')) {
        sleeps.push(ms);
        return Promise.resolve();
      }
      return realSleepms(ms);
    });
    try {
      // 1s, then 10s and 100s capped at 5s.
      for (const run of [
        () => MaxIntervalTestClass.decoratedWorkflow(),
        () => maxIntervalRegisteredWorkflow(),
        () => MaxIntervalTestClass.runStepWorkflow(),
      ]) {
        sleeps.length = 0;
        await expect(run()).rejects.toThrow(DBOSMaxStepRetriesError);
        expect(sleeps).toEqual([1000, 5000, 5000]);
      }

      // The first delay is capped too.
      sleeps.length = 0;
      await expect(MaxIntervalTestClass.cappedFirstWorkflow()).rejects.toThrow(DBOSMaxStepRetriesError);
      expect(sleeps).toEqual([2000, 2000]);

      // A zero cap retries without waiting; an infinite one sets no cap.
      for (const [cap, expected] of [
        [0, []],
        [Infinity, [1000, 10000, 100000]],
      ] as const) {
        sleeps.length = 0;
        await expect(MaxIntervalTestClass.capWorkflow(cap)).rejects.toThrow(DBOSMaxStepRetriesError);
        expect(sleeps).toEqual(expected);
      }
    } finally {
      spy.mockRestore();
    }
  });

  test.each([
    ['ordinary, retried', { retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 }],
    ['ordinary, not retried', {}],
    ['durable', { durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 }],
  ] as const)('body-cancelled-error-is-unrecorded (%s)', async (_label, stepConfig) => {
    cancelledBodyCalls = 0;
    cancelledBodyRejection = undefined;
    const wfid = randomUUID();
    // The step body reports its workflow cancelled; the step call rejects with that error, as is.
    await expect(DBOS.withNextWorkflowID(wfid, () => cancelledBodyWorkflow(stepConfig))).resolves.toBe('rejected');
    expect(cancelledBodyRejection).toBeInstanceOf(DBOSWorkflowCancelledError);
    expect((cancelledBodyRejection as Error).message).toBe(`Workflow ${wfid} has been cancelled`);
    expect(cancelledBodyCalls).toBe(1);
    // No row at the step's ID, nor a backoff sleep after it.
    expect(await DBOS.listWorkflowSteps(wfid)).toEqual([]);
  });

  test('no-registration-startwf', async () => {
    // Invoke an unregistered workflow.
    expect(() => DBOS.startWorkflow(FailureTestClass).noRegWorkflow2(10)).toThrow(DBOSNotRegisteredError);

    // Invoke an unregistered transaction.
    expect(() => DBOS.startWorkflow(new FailureTestClass()).noRegFunction(10)).toThrow(DBOSNotRegisteredError);

    return Promise.resolve();
  });

  class TestStepStatus {
    static count = 0;
    static max_attempts = 5;

    @DBOS.step({ retriesAllowed: true, maxAttempts: TestStepStatus.max_attempts, intervalSeconds: 0 })
    static async stepOne() {
      expect(DBOS.stepID).toBe(0);
      expect(DBOS.stepStatus?.stepID).toBe(0);
      expect(DBOS.stepStatus?.currentAttempt).toBe(TestStepStatus.count + 1);
      expect(DBOS.stepStatus?.maxAttempts).toBe(TestStepStatus.max_attempts);
      TestStepStatus.count += 1;
      if (TestStepStatus.count < TestStepStatus.max_attempts) {
        throw new Error('fail');
      }
      return Promise.resolve();
    }

    @DBOS.step()
    static async stepTwo() {
      expect(DBOS.stepID).toBe(1);
      expect(DBOS.stepStatus?.stepID).toBe(1);
      expect(DBOS.stepStatus?.currentAttempt).toBeUndefined();
      expect(DBOS.stepStatus?.maxAttempts).toBeUndefined();
      return Promise.resolve();
    }

    @DBOS.step()
    static async stepThree() {
      expect(DBOS.stepID).toBe(2);
      return Promise.resolve();
    }

    @DBOS.workflow()
    static async workflow() {
      await TestStepStatus.stepOne();
      await TestStepStatus.stepTwo();
      await TestStepStatus.stepThree();
      return DBOS.workflowID;
    }
  }

  test('test-step-status', async () => {
    await expect(TestStepStatus.workflow()).resolves.toBeTruthy();
  });

  test('non-deterministic-workflow-step', async () => {
    const wfidnds = 'NonDetWFStep';

    await DBOS.withNextWorkflowID(wfidnds, async () => {
      await NDWFS.nondetWorkflow();
    });
    NDWFS.flag = false;

    const ndh = await reexecuteWorkflowById(wfidnds);
    // Instanceof is not preserved by serialization, so we must assert the error code.
    const err = await ndh.getResult().then(
      () => undefined,
      (e: Error) => e,
    );
    expect(getDBOSErrorCode(err!)).toBe(UnexpectedStep);
  });

  test('non-deterministic-workflow-tx', async () => {
    const wfidndt = 'NonDetWFTx';

    await DBOS.withNextWorkflowID(wfidndt, async () => {
      await NDWFT.nondetWorkflow();
    });
    NDWFT.flag = false;

    const ndh = await reexecuteWorkflowById(wfidndt);
    // Instanceof is not preserved by serialization, so we must assert the error code.
    const err = await ndh.getResult().then(
      () => undefined,
      (e: Error) => e,
    );
    expect(getDBOSErrorCode(err!)).toBe(UnexpectedStep);
  });

  test('non-deterministic-child-name', async () => {
    const parentID = randomUUID();
    NDWFChildName.flag = true;
    await DBOS.withNextWorkflowID(parentID, async () => {
      await expect(NDWFChildName.parent()).resolves.toBe('A');
    });

    // The replay starts a different child workflow at the position where childA was recorded.
    NDWFChildName.flag = false;
    const ndh = await reexecuteWorkflowById(parentID);
    const err = await ndh.getResult().then(
      () => undefined,
      (e: Error) => e,
    );
    expect(getDBOSErrorCode(err!)).toBe(UnexpectedStep);
  });

  test('not launched', async () => {
    await DBOS.shutdown();
    const df = DBOS.registerWorkflow(
      async () => {
        return Promise.resolve('Unreached');
      },
      { name: 'unregistered' },
    );

    await expect(df()).rejects.toThrow('`DBOS.launch()` must be called before running workflows');

    await DBOS.launch();
  });
});

class FailureTestClass extends ConfiguredInstance {
  initialize(): Promise<void> {
    return Promise.resolve();
  }

  constructor() {
    super('name');
  }

  static cnt = 0;
  static success: string = '';

  @DBOS.step({ retriesAllowed: false })
  static async testStep(code?: number) {
    const err = code
      ? new DBOSError('test dbos error with code.', code)
      : new DBOSError('test dbos error without code.');
    return Promise.reject(err);
  }

  @DBOS.workflow()
  static async testStepWorkflow(code?: number) {
    return FailureTestClass.testStep(code);
  }

  @DBOS.step({ retriesAllowed: true, intervalSeconds: 1, maxAttempts: 2 })
  static async testFailStep() {
    FailureTestClass.cnt++;
    if (FailureTestClass.cnt !== DBOS.stepStatus!.maxAttempts) {
      throw new Error('bad number');
    }
    return Promise.resolve(FailureTestClass.cnt);
  }

  @DBOS.workflow()
  static async testFailStepWorkflow() {
    return FailureTestClass.testFailStep();
  }

  static sawStepContext = false;

  // Reads no step context, so it is callable both inside and outside a workflow.
  @DBOS.step({ retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 })
  static async alwaysFailsStep() {
    FailureTestClass.cnt++;
    FailureTestClass.sawStepContext = DBOS.stepStatus !== undefined;
    return Promise.reject(new Error('always fails'));
  }

  @DBOS.workflow()
  static async alwaysFailsStepWorkflow() {
    return FailureTestClass.alwaysFailsStep();
  }

  @DBOS.step({ retriesAllowed: false })
  static async testNoRetry() {
    FailureTestClass.cnt++;
    return Promise.reject(new Error('failed no retry'));
  }

  @DBOS.workflow()
  static async testNoRetryWF() {
    return FailureTestClass.testNoRetry();
  }

  @DBOS.workflow()
  static async testShouldRetryFalseRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        return Promise.reject(new Error('permanent'));
      },
      {
        name: 'should-retry-false-run-step',
        retriesAllowed: true,
        maxAttempts: 3,
        intervalSeconds: 0,
        shouldRetry: () => false,
      },
    );
  }

  @DBOS.workflow()
  static async testOrdinaryRetriedRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        return Promise.reject(new Error('temporary'));
      },
      { name: 'ordinary-retried-run-step', retriesAllowed: true, maxAttempts: 3, intervalSeconds: 0 },
    );
  }

  @DBOS.workflow()
  static async testShouldRetryTrueRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        if (FailureTestClass.cnt < 3) {
          return Promise.reject(new Error('temporary'));
        }
        return Promise.resolve(FailureTestClass.cnt);
      },
      {
        name: 'should-retry-true-run-step',
        retriesAllowed: true,
        maxAttempts: 3,
        intervalSeconds: 0,
        shouldRetry: () => true,
      },
    );
  }

  @DBOS.workflow()
  static async testAsyncShouldRetryFalseRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        return Promise.reject(new Error('async permanent'));
      },
      {
        name: 'async-should-retry-false-run-step',
        retriesAllowed: true,
        maxAttempts: 3,
        intervalSeconds: 0,
        shouldRetry: () => Promise.resolve(false),
      },
    );
  }

  @DBOS.workflow()
  static async testThrowingShouldRetryRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        return Promise.reject(new Error('original'));
      },
      {
        name: 'throwing-should-retry-run-step',
        retriesAllowed: true,
        maxAttempts: 3,
        intervalSeconds: 0,
        shouldRetry: () => {
          throw new Error('predicate failed');
        },
      },
    );
  }

  @DBOS.workflow()
  static async testRejectingShouldRetryRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        return Promise.reject(new Error('original'));
      },
      {
        name: 'rejecting-should-retry-run-step',
        retriesAllowed: true,
        maxAttempts: 3,
        intervalSeconds: 0,
        shouldRetry: () => Promise.reject(new Error('predicate rejected')),
      },
    );
  }

  @DBOS.workflow()
  static async testShouldRetryWithoutRetriesRunStep() {
    return await DBOS.runStep(
      () => {
        FailureTestClass.cnt++;
        return Promise.reject(new Error('no retries'));
      },
      {
        name: 'should-retry-without-retries-run-step',
        retriesAllowed: false,
        maxAttempts: 3,
        intervalSeconds: 0,
        shouldRetry: () => {
          FailureTestClass.success = 'shouldRetry called';
          return true;
        },
      },
    );
  }

  @DBOS.step({
    retriesAllowed: true,
    maxAttempts: 3,
    intervalSeconds: 0,
    shouldRetry: () => false,
  })
  static async testShouldRetryFalseDecoratedStep() {
    FailureTestClass.cnt++;
    return Promise.reject(new Error('decorated permanent'));
  }

  @DBOS.workflow()
  static async testShouldRetryFalseDecoratedStepWorkflow() {
    return await FailureTestClass.testShouldRetryFalseDecoratedStep();
  }

  static async noRegWorkflow2(code: number) {
    return Promise.resolve(code + 1);
  }

  async noRegFunction(code: number) {
    return Promise.resolve(code + 1);
  }
}

let cancelledBodyCalls = 0;
let cancelledBodyRejection: unknown = undefined;
const cancelledBodyWorkflow = DBOS.registerWorkflow(
  async (stepConfig: StepConfig) => {
    try {
      await DBOS.runStep(
        async () => {
          cancelledBodyCalls++;
          return Promise.reject(new DBOSWorkflowCancelledError(DBOS.workflowID!));
        },
        { name: 'cancelled-body-step', ...stepConfig },
      );
    } catch (e) {
      // Caught, so the workflow, which is not cancelled, can finish: one that throws its own cancellation waits for it.
      cancelledBodyRejection = e;
      return 'rejected';
    }
    return 'resolved';
  },
  { name: 'cancelledBodyWorkflow' },
);

const maxIntervalConfig = { retriesAllowed: true, maxAttempts: 4, backoffRate: 10, maxIntervalSeconds: 5 };

let chunkedCalls = 0;
const chunkedWaitStep = DBOS.registerStep(
  async () => {
    chunkedCalls++;
    if (chunkedCalls < 2) throw new Error('down');
    return Promise.resolve(chunkedCalls);
  },
  { name: 'chunked-wait-step', retriesAllowed: true, maxAttempts: 2, intervalSeconds: 0.3 },
);
const chunkedWaitWorkflow = DBOS.registerWorkflow(async () => chunkedWaitStep(), { name: 'chunkedWaitWorkflow' });

class MaxIntervalTestClass {
  @DBOS.step(maxIntervalConfig)
  static async flaky(): Promise<void> {
    return Promise.reject(new Error('still down'));
  }

  @DBOS.workflow()
  static async decoratedWorkflow() {
    await MaxIntervalTestClass.flaky();
  }

  @DBOS.workflow()
  static async runStepWorkflow() {
    await DBOS.runStep(async () => Promise.reject(new Error('still down')), {
      name: 'max-interval-run-step',
      ...maxIntervalConfig,
    });
  }

  @DBOS.workflow()
  static async capWorkflow(maxIntervalSeconds: number) {
    await DBOS.runStep(async () => Promise.reject(new Error('still down')), {
      name: 'max-interval-cap-run-step',
      ...maxIntervalConfig,
      maxIntervalSeconds,
    });
  }

  @DBOS.step({ retriesAllowed: true, maxAttempts: 3, intervalSeconds: 10, maxIntervalSeconds: 2 })
  static async cappedFirst(): Promise<void> {
    return Promise.reject(new Error('still down'));
  }

  @DBOS.workflow()
  static async cappedFirstWorkflow() {
    await MaxIntervalTestClass.cappedFirst();
  }
}

const maxIntervalRegisteredStep = DBOS.registerStep(async () => Promise.reject(new Error('still down')), {
  name: 'max-interval-registered-step',
  ...maxIntervalConfig,
});
const maxIntervalRegisteredWorkflow = DBOS.registerWorkflow(async () => maxIntervalRegisteredStep(), {
  name: 'max-interval-registered-workflow',
});

class NDWFS {
  static flag = true;

  @DBOS.step()
  static async stepOne() {
    return Promise.resolve();
  }

  @DBOS.step()
  static async stepTwo() {
    return Promise.resolve();
  }

  @DBOS.workflow()
  static async nondetWorkflow() {
    if (NDWFS.flag) return NDWFS.stepOne();
    return NDWFS.stepTwo();
  }
}

class NDWFT {
  static flag = true;

  @DBOS.step()
  static async stepOne() {
    return Promise.resolve();
  }

  @DBOS.step()
  static async stepTwo() {
    return Promise.resolve();
  }

  @DBOS.workflow()
  static async nondetWorkflow() {
    if (NDWFT.flag) return NDWFT.stepOne();
    return NDWFT.stepTwo();
  }
}

// A parent that starts one of two child workflows, chosen by a flag the test flips between runs.
class NDWFChildName {
  static flag = true;

  @DBOS.workflow()
  static async childA() {
    return Promise.resolve('A');
  }

  @DBOS.workflow()
  static async childB() {
    return Promise.resolve('B');
  }

  @DBOS.workflow()
  static async parent() {
    const h = NDWFChildName.flag
      ? await DBOS.startWorkflow(NDWFChildName).childA()
      : await DBOS.startWorkflow(NDWFChildName).childB();
    return h.getResult();
  }
}
