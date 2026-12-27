import { DBOS, ConfiguredInstance, DBOSClient } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import {
  generateDBOSTestConfig,
  setUpDBOSTestSysDb,
  dropDatabase,
  reexecuteWorkflowById,
  usingSharding,
  lostShardKeys,
  Event,
} from './helpers';
import { dbRetryConfig, sleepms } from '../src/utils';
import { Scheduler, scheduleSignature, schedulerConfig, schedulerLoop } from '../src/scheduler/scheduler';
import {
  createSystemDatabase,
  type SystemDatabase,
  type WorkflowScheduleInternal,
  type WorkflowStatusInternal,
} from '../src/system_database';
import { GlobalLogger } from '../src/telemetry/logs';

// A daily schedule in local time twelve hours from now, so it never fires on its own during a test.
function dailyAwayFromNow(): string {
  const at = new Date(Date.now() + 12 * 60 * 60 * 1000);
  return `${at.getMinutes()} ${at.getHours()} * * *`;
}

describe('dynamic-scheduler-tests', () => {
  let config: DBOSConfig;

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    config.schedulerPollingIntervalMs = 1000;
    // Size the system-DB pool above apply-schedules-concurrent's connection fan-out; with no connect timeout, exhaustion would hang to the jest timeout.
    config.systemDatabasePoolSize = 20;
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
    expect(config.systemDatabaseUrl).toBeDefined();
    // A sharded system database is reset through its router, which serves no DROP DATABASE.
    if (!usingSharding()) await dropDatabase(config.systemDatabaseUrl!);
  });

  beforeEach(async () => {
    await DBOS.launch();
    // Clean up leftover schedules for test isolation
    const existing = await DBOS.listSchedules();
    for (const s of existing) {
      await DBOS.deleteSchedule(s.scheduleName);
    }
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  // ---------------------------------------------------------------------------
  // schedule-crud
  // ---------------------------------------------------------------------------

  async function myWorkflow(_scheduledDate: Date, _context: unknown) {}
  async function otherWorkflow(_scheduledDate: Date, _context: unknown) {}

  const regMyWf = DBOS.registerWorkflow(myWorkflow, { name: 'myWorkflow' });
  const regOtherWf = DBOS.registerWorkflow(otherWorkflow, { name: 'otherWorkflow' });

  const createNightlyWorkflow = DBOS.registerWorkflow(
    async () => {
      try {
        await DBOS.createSchedule({ scheduleName: 'nightly', workflowFn: regMyWf, schedule: '0 0 * * *' });
      } catch {
        return 'failed';
      }
      return 'created';
    },
    { name: 'createNightlyWorkflow' },
  );

  test('schedule-failure-replays-recorded-error', async () => {
    await DBOS.createSchedule({ scheduleName: 'nightly', workflowFn: regMyWf, schedule: '0 0 * * *' });
    const handle = await DBOS.startWorkflow(createNightlyWorkflow)();
    await expect(handle.getResult()).resolves.toBe('failed');
    const steps = await DBOS.listWorkflowSteps(handle.workflowID);
    expect(steps?.map((s) => s.name)).toEqual(['DBOS.createSchedule']);
    expect(steps![0].error?.message).toContain('already exists');
    expect(steps![0].output).toBeNull();

    // With the schedule gone, a replay re-throws the recorded error instead of re-creating it.
    await DBOS.deleteSchedule('nightly');
    const replayed = await reexecuteWorkflowById(handle.workflowID);
    await expect(replayed.getResult()).resolves.toBe('failed');
    expect(await DBOS.getSchedule('nightly')).toBeNull();
  });

  test('schedule-transient-error-is-retried-not-recorded', async () => {
    const savedBackoff = { ...dbRetryConfig };
    dbRetryConfig.initialBackoffSec = 0.05;
    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    const spy = jest
      .spyOn(sysdb, 'createSchedule')
      .mockRejectedValueOnce(Object.assign(new Error('connection lost'), { code: 'ECONNRESET' }));
    try {
      const handle = await DBOS.startWorkflow(createNightlyWorkflow)();
      await expect(handle.getResult()).resolves.toBe('created');
      expect(spy).toHaveBeenCalledTimes(2);
      const steps = await DBOS.listWorkflowSteps(handle.workflowID);
      expect(steps?.map((s) => s.name)).toEqual(['DBOS.createSchedule']);
      expect(steps![0].error).toBeNull();
      expect(await DBOS.getSchedule('nightly')).not.toBeNull();
    } finally {
      spy.mockRestore();
      Object.assign(dbRetryConfig, savedBackoff);
    }
  });

  test('schedule-non-retriable-database-error-is-recorded', async () => {
    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    // XX000 is internal_error, which is not retriable.
    const spy = jest
      .spyOn(sysdb, 'createSchedule')
      .mockRejectedValue(Object.assign(new Error('disk full'), { code: 'XX000' }));
    let workflowID: string;
    try {
      const handle = await DBOS.startWorkflow(createNightlyWorkflow)();
      workflowID = handle.workflowID;
      await expect(handle.getResult()).resolves.toBe('failed');
      const steps = await DBOS.listWorkflowSteps(workflowID);
      expect(steps![0].error?.message).toBe('disk full');
    } finally {
      spy.mockRestore();
    }

    // Once retries give up, the error is the operation's answer: a replay re-throws it rather than re-running.
    const replayed = await reexecuteWorkflowById(workflowID);
    await expect(replayed.getResult()).resolves.toBe('failed');
    expect(await DBOS.getSchedule('nightly')).toBeNull();
  });

  test('schedule-crud', async () => {
    // Create a schedule with context
    await DBOS.createSchedule({
      scheduleName: 'test-schedule',
      workflowFn: regMyWf,
      schedule: '* * * * *',
      context: { env: 'test' },
    });

    // List schedules and verify
    const schedules = await DBOS.listSchedules();
    expect(schedules.length).toBe(1);
    expect(schedules[0].scheduleName).toBe('test-schedule');
    expect(schedules[0].workflowName).toBe('myWorkflow');
    expect(schedules[0].schedule).toBe('* * * * *');
    expect(schedules[0].context).toEqual({ env: 'test' });
    // Verify defaults for new fields
    expect(schedules[0].lastFiredAt).toBeNull();
    expect(schedules[0].automaticBackfill).toBe(false);
    expect(schedules[0].cronTimezone).toBeNull();

    // Get schedule by name
    const sched = await DBOS.getSchedule('test-schedule');
    expect(sched).not.toBeNull();
    expect(sched!.scheduleName).toBe('test-schedule');
    expect(sched!.workflowName).toBe('myWorkflow');
    expect(sched!.schedule).toBe('* * * * *');
    expect(sched!.scheduleId).toBe(schedules[0].scheduleId);
    expect(sched!.context).toEqual({ env: 'test' });
    expect(sched!.lastFiredAt).toBeNull();
    expect(sched!.automaticBackfill).toBe(false);
    expect(sched!.cronTimezone).toBeNull();

    // Get nonexistent schedule
    expect(await DBOS.getSchedule('nonexistent')).toBeNull();

    // Reject invalid cron expression
    await expect(
      DBOS.createSchedule({
        scheduleName: 'bad-schedule',
        workflowFn: regMyWf,
        schedule: 'not a cron',
      }),
    ).rejects.toThrow();

    // Reject duplicate schedule name
    await expect(
      DBOS.createSchedule({
        scheduleName: 'test-schedule',
        workflowFn: regMyWf,
        schedule: '0 0 * * *',
      }),
    ).rejects.toThrow(/already exists/);

    // Create with explicit schedule options
    await DBOS.createSchedule({
      scheduleName: 'tz-schedule',
      workflowFn: regMyWf,
      schedule: '0 0 * * *',
      options: { cronTimezone: 'America/New_York', automaticBackfill: true },
    });
    const tzSched = await DBOS.getSchedule('tz-schedule');
    expect(tzSched).not.toBeNull();
    expect(tzSched!.cronTimezone).toBe('America/New_York');
    expect(tzSched!.automaticBackfill).toBe(true);
    expect(tzSched!.lastFiredAt).toBeNull();
    await DBOS.deleteSchedule('tz-schedule');

    // Reject invalid timezone
    await expect(
      DBOS.createSchedule({
        scheduleName: 'bad-tz',
        workflowFn: regMyWf,
        schedule: '0 0 * * *',
        options: { cronTimezone: 'Not/A/Timezone' },
      }),
    ).rejects.toThrow(/Invalid timezone/);

    // --- list_schedules filters ---
    await DBOS.createSchedule({
      scheduleName: 'other-schedule',
      workflowFn: regOtherWf,
      schedule: '0 0 * * *',
    });
    await DBOS.pauseSchedule('other-schedule');

    // Filter by status
    expect((await DBOS.listSchedules({ status: 'ACTIVE' })).length).toBe(1);
    expect((await DBOS.listSchedules({ status: 'ACTIVE' }))[0].scheduleName).toBe('test-schedule');
    expect((await DBOS.listSchedules({ status: 'PAUSED' })).length).toBe(1);
    expect((await DBOS.listSchedules({ status: 'NONEXISTENT' })).length).toBe(0);

    // Filter by workflow_name
    expect((await DBOS.listSchedules({ workflowName: 'myWorkflow' })).length).toBe(1);
    expect((await DBOS.listSchedules({ workflowName: 'otherWorkflow' })).length).toBe(1);

    // Filter by schedule_name_prefix
    expect((await DBOS.listSchedules({ scheduleNamePrefix: 'test-' })).length).toBe(1);
    expect((await DBOS.listSchedules({ scheduleNamePrefix: 'other-' })).length).toBe(1);
    expect((await DBOS.listSchedules({ scheduleNamePrefix: 'nonexistent-' })).length).toBe(0);

    // Array filters
    expect((await DBOS.listSchedules({ status: ['ACTIVE', 'PAUSED'] })).length).toBe(2);
    expect((await DBOS.listSchedules({ status: ['PAUSED'] })).length).toBe(1);
    expect((await DBOS.listSchedules({ workflowName: ['myWorkflow', 'otherWorkflow'] })).length).toBe(2);
    expect((await DBOS.listSchedules({ workflowName: ['myWorkflow'] })).length).toBe(1);
    expect((await DBOS.listSchedules({ scheduleNamePrefix: ['test-', 'other-'] })).length).toBe(2);
    expect((await DBOS.listSchedules({ scheduleNamePrefix: ['nonexistent-', 'also-nonexistent-'] })).length).toBe(0);

    // Combine filters
    expect((await DBOS.listSchedules({ status: 'ACTIVE', scheduleNamePrefix: 'test-' })).length).toBe(1);
    expect((await DBOS.listSchedules({ status: 'PAUSED', scheduleNamePrefix: 'test-' })).length).toBe(0);

    // Delete schedules
    await DBOS.deleteSchedule('other-schedule');
    await DBOS.deleteSchedule('test-schedule');
    expect(await DBOS.getSchedule('test-schedule')).toBeNull();
    expect((await DBOS.listSchedules()).length).toBe(0);
  });

  // ---------------------------------------------------------------------------
  // apply-schedules
  // ---------------------------------------------------------------------------

  async function targetWorkflow(_scheduledDate: Date, _context: unknown) {}
  const regTargetWf = DBOS.registerWorkflow(targetWorkflow, { name: 'targetWorkflow' });

  async function badApplyWorkflow() {
    await DBOS.applySchedules([
      {
        scheduleName: 'x',
        workflowFn: regTargetWf,
        schedule: '* * * * *',
      },
    ]);
  }
  const regBadApplyWf = DBOS.registerWorkflow(badApplyWorkflow, { name: 'badApplyWorkflow' });

  test('apply-schedules', async () => {
    // Apply two schedules at once, sched-b with options
    await DBOS.applySchedules([
      {
        scheduleName: 'sched-a',
        workflowFn: regMyWf,
        schedule: '* * * * *',
        context: { region: 'us' },
      },
      {
        scheduleName: 'sched-b',
        workflowFn: regOtherWf,
        schedule: '0 0 * * *',
        context: null,
        automaticBackfill: true,
        cronTimezone: 'Asia/Tokyo',
      },
    ]);
    let schedules = await DBOS.listSchedules();
    expect(schedules.length).toBe(2);
    let byName = Object.fromEntries(schedules.map((s) => [s.scheduleName, s]));
    expect(byName['sched-a'].schedule).toBe('* * * * *');
    expect(byName['sched-a'].context).toEqual({ region: 'us' });
    expect(byName['sched-a'].automaticBackfill).toBe(false);
    expect(byName['sched-a'].cronTimezone).toBeNull();
    expect(byName['sched-b'].schedule).toBe('0 0 * * *');
    expect(byName['sched-b'].context).toBeNull();
    expect(byName['sched-b'].automaticBackfill).toBe(true);
    expect(byName['sched-b'].cronTimezone).toBe('Asia/Tokyo');

    // Replace sched-a, add sched-c (sched-b is NOT removed — apply does upsert per schedule)
    await DBOS.applySchedules([
      {
        scheduleName: 'sched-a',
        workflowFn: regMyWf,
        schedule: '0 * * * *',
        context: null,
      },
      {
        scheduleName: 'sched-c',
        workflowFn: regOtherWf,
        schedule: '*/5 * * * *',
        context: [1, 2, 3],
      },
    ]);
    schedules = await DBOS.listSchedules();
    expect(schedules.length).toBe(3);
    byName = Object.fromEntries(schedules.map((s) => [s.scheduleName, s]));
    expect(byName['sched-a'].schedule).toBe('0 * * * *');
    expect(byName['sched-a'].context).toBeNull();
    expect(byName['sched-c'].schedule).toBe('*/5 * * * *');
    expect(byName['sched-c'].context).toEqual([1, 2, 3]);

    // Reject invalid cron
    await expect(
      DBOS.applySchedules([
        {
          scheduleName: 'bad',
          workflowFn: regMyWf,
          schedule: 'not a cron',
          context: null,
        },
      ]),
    ).rejects.toThrow();

    // Reject call from within a workflow
    const handle = await DBOS.startWorkflow(regBadApplyWf)();
    await expect(handle.getResult()).rejects.toThrow(/cannot be called from within a workflow/);

    // Clean up
    await DBOS.deleteSchedule('sched-a');
    await DBOS.deleteSchedule('sched-b');
    await DBOS.deleteSchedule('sched-c');
    expect((await DBOS.listSchedules()).length).toBe(0);
  });

  // ---------------------------------------------------------------------------
  // apply-schedules-preserves-runtime-state
  //
  // Re-applying a schedule updates its definition but preserves runtime state the caller doesn't own (status, last_fired_at).
  // ---------------------------------------------------------------------------

  test('apply-schedules-preserves-runtime-state', async () => {
    await DBOS.applySchedules([
      {
        scheduleName: 'preserve-sched',
        workflowFn: regMyWf,
        schedule: '0 0 1 1 *',
        context: { region: 'us' },
      },
    ]);

    // Simulate runtime state: the user pauses it and the scheduler records a firing.
    await DBOS.pauseSchedule('preserve-sched');
    const firedAt = new Date('2020-01-01T00:00:00.000Z').toISOString();
    await DBOSExecutor.globalInstance!.systemDatabase.updateLastFiredAt('preserve-sched', firedAt);

    // Re-apply the same schedule with a changed definition.
    await DBOS.applySchedules([
      {
        scheduleName: 'preserve-sched',
        workflowFn: regMyWf,
        schedule: '0 0 2 2 *',
        context: { region: 'eu' },
      },
    ]);

    const sched = await DBOS.getSchedule('preserve-sched');
    expect(sched).not.toBeNull();
    // Declared fields are updated...
    expect(sched!.schedule).toBe('0 0 2 2 *');
    expect(sched!.context).toEqual({ region: 'eu' });
    // ...but runtime state is preserved.
    expect(sched!.status).toBe('PAUSED');
    expect(sched!.lastFiredAt).toBe(firedAt);

    await DBOS.deleteSchedule('preserve-sched');
    expect((await DBOS.listSchedules()).length).toBe(0);
  });

  // ---------------------------------------------------------------------------
  // apply-schedules-concurrent
  //
  // Simulates many identical pods booting at once, each applying the same set of
  // schedules concurrently. Every call should succeed and the schedules should
  // end up applied exactly once — none of the calls should fail on a unique
  // constraint violation from the delete-then-insert race inside applySchedules.
  // ---------------------------------------------------------------------------

  test('apply-schedules-concurrent', async () => {
    // Each call holds a pooled connection for its transaction; beforeAll sizes the pool above POD_COUNT so the overlap can't exhaust it.
    const POD_COUNT = 8;
    const desired = [
      {
        scheduleName: 'pod-sched-a',
        workflowFn: regMyWf,
        schedule: '* * * * *',
        context: { region: 'us' },
      },
      {
        scheduleName: 'pod-sched-b',
        workflowFn: regOtherWf,
        schedule: '0 0 * * *',
        context: { region: 'eu' },
      },
    ];

    try {
      // All "pods" apply the identical schedule set at the same time.
      const results = await Promise.allSettled(Array.from({ length: POD_COUNT }, () => DBOS.applySchedules(desired)));

      const failures = results.filter((r) => r.status === 'rejected') as PromiseRejectedResult[];
      expect(failures.map((f) => `${f.reason}`)).toEqual([]);

      // The schedules should be applied exactly once, with the expected contents.
      const schedules = await DBOS.listSchedules();
      const byName = Object.fromEntries(schedules.map((s) => [s.scheduleName, s]));
      expect(Object.keys(byName).sort()).toEqual(['pod-sched-a', 'pod-sched-b']);
      expect(byName['pod-sched-a'].schedule).toBe('* * * * *');
      expect(byName['pod-sched-a'].context).toEqual({ region: 'us' });
      expect(byName['pod-sched-b'].schedule).toBe('0 0 * * *');
      expect(byName['pod-sched-b'].context).toEqual({ region: 'eu' });

      // Re-applying updates the definition in place but preserves schedule_id; the scheduler detects the change itself, so an unchanged re-apply stays a no-op.
      const originalIdA = byName['pod-sched-a'].scheduleId;
      await DBOS.applySchedules([
        { scheduleName: 'pod-sched-a', workflowFn: regMyWf, schedule: '*/5 * * * *', context: { region: 'us-west' } },
      ]);
      const reapplied = Object.fromEntries((await DBOS.listSchedules()).map((s) => [s.scheduleName, s]));
      expect((await DBOS.listSchedules()).length).toBe(2);
      expect(reapplied['pod-sched-a'].scheduleId).toBe(originalIdA);
      expect(reapplied['pod-sched-a'].schedule).toBe('*/5 * * * *');
      expect(reapplied['pod-sched-a'].context).toEqual({ region: 'us-west' });
    } finally {
      await DBOS.deleteSchedule('pod-sched-a');
      await DBOS.deleteSchedule('pod-sched-b');
    }
  });

  // ---------------------------------------------------------------------------
  // apply-schedules-live-update
  //
  // Re-applying a changed schedule must take effect live: the scheduler detects the
  // changed definition and restarts the running loop with the new context.
  // ---------------------------------------------------------------------------

  const liveUpdateResults: { contexts: unknown[] } = { contexts: [] };
  async function liveUpdateWorkflow(_scheduledDate: Date, context: unknown) {
    liveUpdateResults.contexts.push(context);
    await Promise.resolve();
  }
  const regLiveUpdateWf = DBOS.registerWorkflow(liveUpdateWorkflow, { name: 'liveUpdateWorkflow' });

  test('apply-schedules-live-update', async () => {
    liveUpdateResults.contexts = [];
    const isVersion = (c: unknown, v: number) => JSON.stringify(c) === JSON.stringify({ version: v });

    try {
      await DBOS.applySchedules([
        { scheduleName: 'live-update', workflowFn: regLiveUpdateWf, schedule: '* * * * * *', context: { version: 1 } },
      ]);
      await retryUntilSuccess(() => {
        expect(liveUpdateResults.contexts.some((c) => isVersion(c, 1))).toBe(true);
      });

      // Re-apply the same schedule with a new context.
      const countBefore = liveUpdateResults.contexts.length;
      await DBOS.applySchedules([
        { scheduleName: 'live-update', workflowFn: regLiveUpdateWf, schedule: '* * * * * *', context: { version: 2 } },
      ]);

      // Re-applying changes the definition, which the poller detects and uses to restart the loop with the new context; use a generous budget since during the handoff the old loop can still claim shared per-second workflow IDs, so a firing or two may land as version 1.
      await retryUntilSuccess(() => {
        const v2 = liveUpdateResults.contexts.slice(countBefore).filter((c) => isVersion(c, 2));
        expect(v2.length).toBeGreaterThanOrEqual(2);
      }, 30000);
    } finally {
      await DBOS.deleteSchedule('live-update');
    }
  });

  // ---------------------------------------------------------------------------
  // update-schedule
  //
  // updateSchedule edits a schedule's definition in place, preserving runtime
  // state the caller doesn't own (schedule id, status, last_fired_at).
  // ---------------------------------------------------------------------------

  test('update-schedule', async () => {
    await DBOS.createSchedule({
      scheduleName: 'update-sched',
      workflowFn: regMyWf,
      schedule: '0 0 1 1 *',
      context: { region: 'us' },
      options: { cronTimezone: 'America/New_York', automaticBackfill: true, queueName: 'q1' },
    });

    // Simulate runtime state the caller doesn't own.
    await DBOS.pauseSchedule('update-sched');
    const firedAt = new Date('2020-01-01T00:00:00.000Z').toISOString();
    await DBOSExecutor.globalInstance!.systemDatabase.updateLastFiredAt('update-sched', firedAt);
    const originalId = (await DBOS.getSchedule('update-sched'))!.scheduleId;

    // Update only the cadence and context.
    await DBOS.updateSchedule('update-sched', { schedule: '0 0 2 2 *', context: { region: 'eu' } });
    let sched = (await DBOS.getSchedule('update-sched'))!;
    expect(sched.schedule).toBe('0 0 2 2 *');
    expect(sched.context).toEqual({ region: 'eu' });
    // Untouched fields — declared and runtime — are preserved.
    expect(sched.scheduleId).toBe(originalId);
    expect(sched.status).toBe('PAUSED');
    expect(sched.lastFiredAt).toBe(firedAt);
    expect(sched.cronTimezone).toBe('America/New_York');
    expect(sched.automaticBackfill).toBe(true);
    expect(sched.queueName).toBe('q1');

    // A single-field update leaves everything else alone.
    await DBOS.updateSchedule('update-sched', { cronTimezone: 'Asia/Tokyo' });
    sched = (await DBOS.getSchedule('update-sched'))!;
    expect(sched.cronTimezone).toBe('Asia/Tokyo');
    expect(sched.schedule).toBe('0 0 2 2 *');
    expect(sched.context).toEqual({ region: 'eu' });

    // null clears nullable fields; automaticBackfill can be toggled off.
    await DBOS.updateSchedule('update-sched', {
      cronTimezone: null,
      queueName: null,
      automaticBackfill: false,
    });
    sched = (await DBOS.getSchedule('update-sched'))!;
    expect(sched.cronTimezone).toBeNull();
    expect(sched.queueName).toBeNull();
    expect(sched.automaticBackfill).toBe(false);

    // Passing `context` explicitly as `undefined` sets it to an empty context — distinct
    // from omitting the key (which leaves it unchanged, as verified above at 'Asia/Tokyo').
    expect((await DBOS.getSchedule('update-sched'))!.context).toEqual({ region: 'eu' });
    await DBOS.updateSchedule('update-sched', { context: undefined });
    sched = (await DBOS.getSchedule('update-sched'))!;
    expect(sched.context).toBeUndefined();
    expect(sched.schedule).toBe('0 0 2 2 *'); // untouched

    // An empty update on an existing schedule is a no-op.
    await DBOS.updateSchedule('update-sched', {});
    expect((await DBOS.getSchedule('update-sched'))!.schedule).toBe('0 0 2 2 *');

    // Reject an invalid cron expression.
    await expect(DBOS.updateSchedule('update-sched', { schedule: 'not a cron' })).rejects.toThrow();
    // Reject an invalid timezone.
    await expect(DBOS.updateSchedule('update-sched', { cronTimezone: 'Not/A/Timezone' })).rejects.toThrow(
      /Invalid timezone/,
    );
    // Reject updating a schedule that does not exist.
    await expect(DBOS.updateSchedule('nonexistent', { schedule: '* * * * *' })).rejects.toThrow(/not found/);
    await expect(DBOS.updateSchedule('nonexistent', {})).rejects.toThrow(/not found/);

    await DBOS.deleteSchedule('update-sched');
    expect((await DBOS.listSchedules()).length).toBe(0);
  });

  // ---------------------------------------------------------------------------
  // update-schedule-live-update
  //
  // An in-place update must take effect live: the scheduler detects the changed
  // definition and restarts the running loop with the new context.
  // ---------------------------------------------------------------------------

  test('update-schedule-live-update', async () => {
    liveUpdateResults.contexts = [];
    const isVersion = (c: unknown, v: number) => JSON.stringify(c) === JSON.stringify({ version: v });

    try {
      await DBOS.createSchedule({
        scheduleName: 'update-live',
        workflowFn: regLiveUpdateWf,
        schedule: '* * * * * *',
        context: { version: 1 },
      });
      await retryUntilSuccess(() => {
        expect(liveUpdateResults.contexts.some((c) => isVersion(c, 1))).toBe(true);
      });

      const countBefore = liveUpdateResults.contexts.length;
      await DBOS.updateSchedule('update-live', { context: { version: 2 } });

      // The poller detects the changed definition and restarts the loop with the new context; use a generous budget since during the handoff the old loop can still claim shared per-second workflow IDs, so a firing or two may land as version 1.
      await retryUntilSuccess(() => {
        const v2 = liveUpdateResults.contexts.slice(countBefore).filter((c) => isVersion(c, 2));
        expect(v2.length).toBeGreaterThanOrEqual(2);
      }, 30000);
    } finally {
      await DBOS.deleteSchedule('update-live');
    }
  });

  // ---------------------------------------------------------------------------
  // schedule-crud-from-workflow
  // ---------------------------------------------------------------------------

  async function crudWorkflow() {
    await DBOS.createSchedule({
      scheduleName: 'wf-schedule',
      workflowFn: regTargetWf,
      schedule: '* * * * *',
      context: { from: 'workflow' },
    });

    const schedules = await DBOS.listSchedules();
    expect(schedules.length).toBe(1);
    expect(schedules[0].scheduleName).toBe('wf-schedule');
    expect(schedules[0].context).toEqual({ from: 'workflow' });

    await DBOS.updateSchedule('wf-schedule', { context: { from: 'update' } });

    const sched = await DBOS.getSchedule('wf-schedule');
    expect(sched).not.toBeNull();
    expect(sched!.scheduleName).toBe('wf-schedule');
    expect(sched!.context).toEqual({ from: 'update' });

    await DBOS.deleteSchedule('wf-schedule');
    expect(await DBOS.getSchedule('wf-schedule')).toBeNull();
  }
  const regCrudWf = DBOS.registerWorkflow(crudWorkflow, { name: 'crudWorkflow' });

  test('schedule-crud-from-workflow', async () => {
    const handle = await DBOS.startWorkflow(regCrudWf)();
    await handle.getResult();

    const steps = await DBOS.listWorkflowSteps(handle.workflowID);
    expect(steps).toBeDefined();
    const stepNames = steps!.map((s) => s.name);
    expect(stepNames).toEqual([
      'DBOS.createSchedule',
      'DBOS.listSchedules',
      'DBOS.updateSchedule',
      'DBOS.getSchedule',
      'DBOS.deleteSchedule',
      'DBOS.getSchedule',
    ]);

    // Fork the workflow and verify same steps
    const forkedHandle = await DBOS.forkWorkflow(handle.workflowID, steps!.length);
    await forkedHandle.getResult();
    const forkedSteps = await DBOS.listWorkflowSteps(forkedHandle.workflowID);
    expect(forkedSteps!.map((s) => s.name)).toEqual(stepNames);
  });

  // ---------------------------------------------------------------------------
  // Dynamic scheduler firing tests
  // ---------------------------------------------------------------------------

  async function retryUntilSuccess(
    fn: () => void | Promise<void>,
    timeoutMs: number = 10000,
    intervalMs: number = 200,
  ): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    let lastError: Error | undefined;
    while (Date.now() < deadline) {
      try {
        await fn();
        return;
      } catch (e) {
        lastError = e as Error;
        await sleepms(intervalMs);
      }
    }
    throw lastError ?? new Error('retryUntilSuccess timed out');
  }

  // --- Firing test workflows ---
  const firesCounterA: { dates: Date[]; contexts: unknown[] } = { dates: [], contexts: [] };
  const firesCounterB: { dates: Date[]; contexts: unknown[] } = { dates: [], contexts: [] };
  async function firesWorkflowA(scheduledDate: Date, context: object) {
    firesCounterA.dates.push(scheduledDate);
    firesCounterA.contexts.push(context);
    await Promise.resolve();
  }
  async function firesWorkflowB(scheduledDate: Date, context: object) {
    firesCounterB.dates.push(scheduledDate);
    firesCounterB.contexts.push(context);
    await Promise.resolve();
  }
  const regFiresA = DBOS.registerWorkflow(firesWorkflowA, { name: 'firesWorkflowA' });
  const regFiresB = DBOS.registerWorkflow(firesWorkflowB, { name: 'firesWorkflowB' });

  test('dynamic-scheduler-fires', async () => {
    firesCounterA.dates = [];
    firesCounterA.contexts = [];
    firesCounterB.dates = [];
    firesCounterB.contexts = [];

    await DBOS.createSchedule({
      scheduleName: 'fire-a',
      workflowFn: regFiresA,
      schedule: '* * * * * *',
      context: { key: 'alpha' },
    });
    await DBOS.createSchedule({
      scheduleName: 'fire-b',
      workflowFn: regFiresB,
      schedule: '* * * * * *',
      context: { key: 'beta' },
      options: { cronTimezone: 'America/New_York' },
    });

    await retryUntilSuccess(() => {
      expect(firesCounterA.dates.length).toBeGreaterThanOrEqual(2);
      expect(firesCounterB.dates.length).toBeGreaterThanOrEqual(2);
    });

    // Verify contexts
    for (const ctx of firesCounterA.contexts) {
      expect(ctx).toEqual({ key: 'alpha' });
    }
    for (const ctx of firesCounterB.contexts) {
      expect(ctx).toEqual({ key: 'beta' });
    }

    // Verify lastFiredAt is set on both schedules as valid UTC timestamps
    const schedA = await DBOS.getSchedule('fire-a');
    expect(schedA).not.toBeNull();
    expect(schedA!.lastFiredAt).not.toBeNull();
    expect(schedA!.lastFiredAt!).toMatch(/Z$/);
    const lastFiredA = new Date(schedA!.lastFiredAt!);
    expect(lastFiredA.getTime()).not.toBeNaN();
    expect(lastFiredA.getTime()).toBeLessThanOrEqual(Date.now());

    const schedB = await DBOS.getSchedule('fire-b');
    expect(schedB).not.toBeNull();
    expect(schedB!.lastFiredAt).not.toBeNull();
    expect(schedB!.lastFiredAt!).toMatch(/Z$/);
    const lastFiredB = new Date(schedB!.lastFiredAt!);
    expect(lastFiredB.getTime()).not.toBeNaN();
    expect(lastFiredB.getTime()).toBeLessThanOrEqual(Date.now());
    expect(schedB!.cronTimezone).toBe('America/New_York');

    await DBOS.deleteSchedule('fire-a');
    await DBOS.deleteSchedule('fire-b');
  });

  // --- Delete stops firing ---
  let deleteCounter = 0;
  async function deleteTestWorkflow(_scheduledDate: Date, _context: unknown) {
    deleteCounter++;
    await Promise.resolve();
  }
  const regDeleteWf = DBOS.registerWorkflow(deleteTestWorkflow, { name: 'deleteTestWorkflow' });

  test('dynamic-scheduler-delete-stops-firing', async () => {
    deleteCounter = 0;

    await DBOS.createSchedule({
      scheduleName: 'delete-test',
      workflowFn: regDeleteWf,
      schedule: '* * * * * *',
    });

    await retryUntilSuccess(() => {
      expect(deleteCounter).toBeGreaterThanOrEqual(1);
    });

    await DBOS.deleteSchedule('delete-test');
    await sleepms(3000);
    const snapshot = deleteCounter;
    await sleepms(3000);
    expect(deleteCounter).toBe(snapshot);
  });

  // --- Add after launch ---
  let addAfterCounter = 0;
  async function addAfterWorkflow(_scheduledDate: Date, _context: unknown) {
    addAfterCounter++;
    await Promise.resolve();
  }
  const regAddAfterWf = DBOS.registerWorkflow(addAfterWorkflow, { name: 'addAfterWorkflow' });

  test('dynamic-scheduler-add-after-launch', async () => {
    addAfterCounter = 0;
    await sleepms(2000);
    expect(addAfterCounter).toBe(0);

    await DBOS.createSchedule({
      scheduleName: 'add-after',
      workflowFn: regAddAfterWf,
      schedule: '* * * * * *',
    });

    await retryUntilSuccess(() => {
      expect(addAfterCounter).toBeGreaterThanOrEqual(2);
    });

    await DBOS.deleteSchedule('add-after');
  });

  // --- Replace schedule ---
  const replaceResults: { count: number; contexts: unknown[] } = { count: 0, contexts: [] };
  async function replaceWorkflow(_scheduledDate: Date, context: unknown) {
    replaceResults.count++;
    replaceResults.contexts.push(context);
    await Promise.resolve();
  }
  const regReplaceWf = DBOS.registerWorkflow(replaceWorkflow, { name: 'replaceWorkflow' });

  test('dynamic-scheduler-replace-schedule', async () => {
    replaceResults.count = 0;
    replaceResults.contexts = [];

    // A daily schedule that won't fire on its own during the test
    await DBOS.createSchedule({
      scheduleName: 'replace-test',
      workflowFn: regReplaceWf,
      schedule: dailyAwayFromNow(),
      context: { version: 'v1' },
    });
    await sleepms(3000);
    expect(replaceResults.count).toBe(0);

    // Delete + create every-second schedule with v2 context
    await DBOS.deleteSchedule('replace-test');
    await DBOS.createSchedule({
      scheduleName: 'replace-test',
      workflowFn: regReplaceWf,
      schedule: '* * * * * *',
      context: { version: 'v2' },
    });

    await retryUntilSuccess(() => {
      expect(replaceResults.count).toBeGreaterThanOrEqual(2);
    });
    // All firings so far should have v2 context
    for (const ctx of replaceResults.contexts) {
      expect(ctx).toEqual({ version: 'v2' });
    }

    // Replace again with v3
    const snapshot = replaceResults.count;
    await DBOS.deleteSchedule('replace-test');
    // Wait for polling loop to detect deletion and stop the old loop
    await sleepms(3000);
    replaceResults.contexts = [];
    await DBOS.createSchedule({
      scheduleName: 'replace-test',
      workflowFn: regReplaceWf,
      schedule: '* * * * * *',
      context: { version: 'v3' },
    });

    await retryUntilSuccess(() => {
      expect(replaceResults.count).toBeGreaterThanOrEqual(snapshot + 2);
    });
    // New firings should have v3 context
    for (const ctx of replaceResults.contexts) {
      expect(ctx).toEqual({ version: 'v3' });
    }

    await DBOS.deleteSchedule('replace-test');
  });

  // --- Long schedule shutdown ---
  let longCounter = 0;
  async function longScheduleWorkflow(_scheduledDate: Date, _context: unknown) {
    longCounter++;
    await Promise.resolve();
  }
  const regLongWf = DBOS.registerWorkflow(longScheduleWorkflow, { name: 'longScheduleWorkflow' });

  test('dynamic-scheduler-long-schedule-shutdown', async () => {
    longCounter = 0;

    await DBOS.createSchedule({
      scheduleName: 'long-test',
      workflowFn: regLongWf,
      schedule: dailyAwayFromNow(),
    });

    await sleepms(3000);
    expect(longCounter).toBe(0);
    // Test passes if DBOS.shutdown() in afterEach doesn't hang/timeout
  });

  // --- Pause/Resume ---
  let pauseCounter = 0;
  async function pauseWorkflow(_scheduledDate: Date, _context: unknown) {
    pauseCounter++;
    await Promise.resolve();
  }
  const regPauseWf = DBOS.registerWorkflow(pauseWorkflow, { name: 'pauseWorkflow' });

  test('dynamic-scheduler-pause-resume', async () => {
    pauseCounter = 0;

    await DBOS.createSchedule({
      scheduleName: 'pause-test',
      workflowFn: regPauseWf,
      schedule: '* * * * * *',
    });

    await retryUntilSuccess(() => {
      expect(pauseCounter).toBeGreaterThanOrEqual(1);
    });

    // Pause
    await DBOS.pauseSchedule('pause-test');
    const pausedSched = await DBOS.getSchedule('pause-test');
    expect(pausedSched!.status).toBe('PAUSED');

    await sleepms(3000);
    const snapshot = pauseCounter;
    await sleepms(3000);
    expect(pauseCounter).toBe(snapshot);

    // Resume
    await DBOS.resumeSchedule('pause-test');
    const resumedSched = await DBOS.getSchedule('pause-test');
    expect(resumedSched!.status).toBe('ACTIVE');

    await retryUntilSuccess(() => {
      expect(pauseCounter).toBeGreaterThan(snapshot);
    });

    await DBOS.deleteSchedule('pause-test');
  });

  // --- Event receivers restart ---
  const restartDates: Date[] = [];
  async function restartWorkflow(scheduledDate: Date, _context: unknown) {
    restartDates.push(new Date(scheduledDate));
    await Promise.resolve();
  }
  const regRestartWf = DBOS.registerWorkflow(restartWorkflow, { name: 'restartWorkflow' });

  // A receiver whose next initialize() can be made to fail once, to check that a failed init can be retried.
  let failReceiverInit = false;
  DBOS.registerLifecycleCallback({
    initialize: async () => {
      await Promise.resolve();
      if (failReceiverInit) {
        failReceiverInit = false;
        throw new Error('receiver init failed');
      }
    },
  });

  async function initReceiversInWorkflow() {
    await DBOS.initEventReceivers();
  }
  const regInitReceiversWf = DBOS.registerWorkflow(initReceiversInWorkflow, { name: 'initReceiversInWorkflow' });
  async function deactivateReceiversInWorkflow() {
    await DBOS.deactivateEventReceivers();
  }
  const regDeactivateReceiversWf = DBOS.registerWorkflow(deactivateReceiversInWorkflow, {
    name: 'deactivateReceiversInWorkflow',
  });

  test('dynamic-scheduler-receivers-restart', async () => {
    restartDates.length = 0;

    await DBOS.createSchedule({
      scheduleName: 'restart-test',
      workflowFn: regRestartWf,
      schedule: '* * * * * *',
    });

    await retryUntilSuccess(() => {
      expect(restartDates.length).toBeGreaterThanOrEqual(1);
    });

    // Deactivate stops dispatch, so no runs execute here, but the schedule keeps enqueueing them; a second deactivate is a no-op
    await DBOS.deactivateEventReceivers();
    await DBOS.deactivateEventReceivers();
    await sleepms(2000);
    const snapshot = restartDates.length;
    const enqueued = async () =>
      (await DBOS.listWorkflows({ scheduleName: 'restart-test', status: 'ENQUEUED', loadInput: false })).length;
    const enqueuedBefore = await enqueued();
    await sleepms(3000);
    expect(restartDates.length).toBe(snapshot);
    expect(await enqueued()).toBeGreaterThan(enqueuedBefore);

    // Receivers can't be started or stopped from inside a workflow
    await expect(regInitReceiversWf()).rejects.toThrow('inside a workflow');
    await expect(regDeactivateReceiversWf()).rejects.toThrow('inside a workflow');

    // A failed init tears down what it started, so a retry isn't a silent no-op
    failReceiverInit = true;
    try {
      await expect(DBOS.initEventReceivers()).rejects.toThrow('receiver init failed');
    } finally {
      failReceiverInit = false;
    }

    // Reinitializing resumes firing; a second init is a no-op (a duplicate loop would outlive shutdown).
    // Require a run scheduled after the restart: a run enqueued before deactivating could otherwise be dispatched late.
    const restartedAt = Date.now();
    await DBOS.initEventReceivers();
    await DBOS.initEventReceivers();
    await retryUntilSuccess(() => {
      expect(restartDates.some((d) => d.getTime() > restartedAt)).toBe(true);
    });

    // Overlapping calls run one at a time in call order, so receivers end up running
    const overlappedAt = Date.now();
    await Promise.all([
      DBOS.deactivateEventReceivers(),
      DBOS.initEventReceivers(),
      DBOS.deactivateEventReceivers(),
      DBOS.initEventReceivers(),
    ]);
    await retryUntilSuccess(() => {
      expect(restartDates.some((d) => d.getTime() > overlappedAt)).toBe(true);
    });

    // A failed init rolls back under the lock, so it can't undo an init queued behind it
    await DBOS.deactivateEventReceivers();
    failReceiverInit = true;
    try {
      const results = await Promise.allSettled([DBOS.initEventReceivers(), DBOS.initEventReceivers()]);
      expect(results.map((r) => r.status)).toEqual(['rejected', 'fulfilled']);
    } finally {
      failReceiverInit = false;
    }
    const retriedAt = Date.now();
    await retryUntilSuccess(() => {
      expect(restartDates.some((d) => d.getTime() > retriedAt)).toBe(true);
    });

    await DBOS.deleteSchedule('restart-test');
  });

  // ---------------------------------------------------------------------------
  // Trigger schedule
  // ---------------------------------------------------------------------------
  const triggerResults: { dates: Date[]; contexts: unknown[] } = { dates: [], contexts: [] };
  async function triggerWorkflow(scheduledDate: Date, context: unknown) {
    triggerResults.dates.push(scheduledDate);
    triggerResults.contexts.push(context);
    await Promise.resolve();
  }
  const regTriggerWf = DBOS.registerWorkflow(triggerWorkflow, { name: 'triggerWorkflow' });

  test('trigger-schedule', async () => {
    triggerResults.dates = [];
    triggerResults.contexts = [];

    // A daily schedule that won't fire on its own during the test
    await DBOS.createSchedule({
      scheduleName: 'trigger-test',
      workflowFn: regTriggerWf,
      schedule: dailyAwayFromNow(),
      context: { source: 'trigger' },
    });

    // Manually trigger
    const before = new Date();
    const handle = await DBOS.triggerSchedule('trigger-test');
    await handle.getResult();

    expect(triggerResults.dates.length).toBe(1);
    expect(triggerResults.dates[0].getTime()).toBeGreaterThanOrEqual(before.getTime());
    const after = new Date();
    expect(triggerResults.dates[0].getTime()).toBeLessThanOrEqual(after.getTime());
    expect(triggerResults.contexts[0]).toEqual({ source: 'trigger' });

    // Trigger again — should produce a second firing
    const handle2 = await DBOS.triggerSchedule('trigger-test');
    await handle2.getResult();
    expect(triggerResults.dates.length).toBe(2);

    // Triggering a nonexistent schedule should throw
    await expect(DBOS.triggerSchedule('nonexistent')).rejects.toThrow(/not found/);

    await DBOS.deleteSchedule('trigger-test');
  });

  // ---------------------------------------------------------------------------
  // Query workflows by the schedule that enqueued them
  // ---------------------------------------------------------------------------
  async function scheduledWorkflow(_scheduledDate: Date, _context: unknown) {}
  const regScheduledWf = DBOS.registerWorkflow(scheduledWorkflow, { name: 'scheduledWorkflow' });

  async function manualWorkflow() {
    return Promise.resolve('manual');
  }
  const regManualWf = DBOS.registerWorkflow(manualWorkflow, { name: 'manualWorkflow' });

  test('list-workflows-by-schedule-name', async () => {
    // A directly-invoked workflow has no scheduleName and is not returned by the scheduleName filter.
    const manualHandle = await DBOS.startWorkflow(regManualWf)();
    expect(await manualHandle.getResult()).toBe('manual');
    const manualStatus = await DBOS.listWorkflows({ workflowIDs: [manualHandle.workflowID] });
    expect(manualStatus.length).toBe(1);
    expect(manualStatus[0].scheduleName).toBeUndefined();

    // Two distinct schedules sharing the same workflow function. scheduleName is what
    // distinguishes their runs, since both have the same workflow name.
    for (const name of ['search-a', 'search-b']) {
      await DBOS.createSchedule({
        scheduleName: name,
        workflowFn: regScheduledWf,
        schedule: dailyAwayFromNow(),
      });
    }

    const handleA = await DBOS.triggerSchedule('search-a');
    const handleB = await DBOS.triggerSchedule('search-b');
    await handleA.getResult();
    await handleB.getResult();

    // Filter by a single schedule name
    const runsA = await DBOS.listWorkflows({ scheduleName: 'search-a' });
    expect(runsA.length).toBe(1);
    expect(runsA[0].workflowID).toBe(handleA.workflowID);
    expect(runsA[0].scheduleName).toBe('search-a');
    expect(runsA[0].workflowName).toBe('scheduledWorkflow');

    // Filter by a list of schedule names
    const runsBoth = await DBOS.listWorkflows({ scheduleName: ['search-a', 'search-b'] });
    expect(new Set(runsBoth.map((w) => w.workflowID))).toEqual(new Set([handleA.workflowID, handleB.workflowID]));
    expect(runsBoth.every((w) => w.scheduleName === 'search-a' || w.scheduleName === 'search-b')).toBe(true);

    // A schedule name that produced no runs returns nothing
    expect(await DBOS.listWorkflows({ scheduleName: 'never-fired' })).toEqual([]);

    await DBOS.deleteSchedule('search-a');
    await DBOS.deleteSchedule('search-b');
  });

  // ---------------------------------------------------------------------------
  // Backfill schedule
  // ---------------------------------------------------------------------------
  const backfillResults: { dates: Date[]; contexts: unknown[] } = { dates: [], contexts: [] };
  async function backfillWorkflow(scheduledDate: Date, context: unknown) {
    backfillResults.dates.push(scheduledDate);
    backfillResults.contexts.push(context);
    await Promise.resolve();
  }
  const regBackfillWf = DBOS.registerWorkflow(backfillWorkflow, { name: 'backfillWorkflow' });

  test('backfill-schedule', async () => {
    // Helper: compute local-time midnight for a given date (cron uses local time)
    function localMidnight(year: number, month: number, day: number): Date {
      return new Date(year, month - 1, day, 0, 0, 0, 0);
    }
    // Helper: compute a local-time Date from components
    function localTime(year: number, month: number, day: number, hour: number, minute: number): Date {
      return new Date(year, month - 1, day, hour, minute, 0, 0);
    }

    // Helper to run a backfill and verify exact scheduled dates
    async function testBackfill(scheduleName: string, cronExpr: string, start: Date, end: Date, expectedDates: Date[]) {
      backfillResults.dates = [];
      backfillResults.contexts = [];

      await DBOS.createSchedule({
        scheduleName,
        workflowFn: regBackfillWf,
        schedule: cronExpr,
        context: { source: scheduleName },
      });
      // Pause so the live scheduler loop doesn't also invoke backfillWorkflow
      // and add extra entries to the shared backfillResults array.
      await DBOS.pauseSchedule(scheduleName);

      const handles = await DBOS.backfillSchedule(scheduleName, start, end);
      expect(handles.length).toBe(expectedDates.length);

      for (const h of handles) {
        await h.getResult();
      }

      expect(backfillResults.dates.length).toBe(expectedDates.length);
      const actualSorted = backfillResults.dates.map((d) => d.getTime()).sort((a, b) => a - b);
      const expectedSorted = expectedDates.map((d) => d.getTime()).sort((a, b) => a - b);
      expect(actualSorted).toEqual(expectedSorted);

      for (const ctx of backfillResults.contexts) {
        expect(ctx).toEqual({ source: scheduleName });
      }
      // Backfilled ticks don't move last_fired_at; only a live tick (if one slipped in before the pause) can.
      const last = (await DBOS.getSchedule(scheduleName))?.lastFiredAt ?? null;
      expect(last === null || Date.parse(last) >= end.getTime()).toBe(true);

      await DBOS.deleteSchedule(scheduleName);
    }

    // --- Every-minute schedule: backfill 6 minutes ---
    // "* * * * *" fires every minute. Window: 10:00 to 10:06 (local).
    // Expected fires at :01, :02, :03, :04, :05 (5 fires).
    const everyMinStart = localTime(2025, 1, 15, 10, 0);
    const everyMinEnd = localTime(2025, 1, 15, 10, 6);
    await testBackfill('backfill-every-min', '* * * * *', everyMinStart, everyMinEnd, [
      localTime(2025, 1, 15, 10, 1),
      localTime(2025, 1, 15, 10, 2),
      localTime(2025, 1, 15, 10, 3),
      localTime(2025, 1, 15, 10, 4),
      localTime(2025, 1, 15, 10, 5),
    ]);

    // --- Every-two-hours schedule: backfill 12 hours ---
    // "0 */2 * * *" fires at even hours: 00:00, 02:00, 04:00, ...
    // Window: 01:00 to 13:00 (local) on 2025-01-15.
    // Expected fires: 02:00, 04:00, 06:00, 08:00, 10:00, 12:00 (6 fires).
    const every2hStart = localTime(2025, 1, 15, 1, 0);
    const every2hEnd = localTime(2025, 1, 15, 13, 0);
    await testBackfill('backfill-every-2h', '0 */2 * * *', every2hStart, every2hEnd, [
      localTime(2025, 1, 15, 2, 0),
      localTime(2025, 1, 15, 4, 0),
      localTime(2025, 1, 15, 6, 0),
      localTime(2025, 1, 15, 8, 0),
      localTime(2025, 1, 15, 10, 0),
      localTime(2025, 1, 15, 12, 0),
    ]);

    // --- Every Thursday schedule: backfill ~6 weeks ---
    // "0 0 * * 4" fires at midnight every Thursday (local time).
    // Window: 2025-01-01 (Wednesday) to 2025-02-14 (Friday), exclusive end.
    // Thursdays in range: Jan 2, 9, 16, 23, 30, Feb 6, 13 (7 fires).
    const thuStart = localMidnight(2025, 1, 1);
    const thuEnd = localMidnight(2025, 2, 14);
    await testBackfill('backfill-every-thu', '0 0 * * 4', thuStart, thuEnd, [
      localMidnight(2025, 1, 2),
      localMidnight(2025, 1, 9),
      localMidnight(2025, 1, 16),
      localMidnight(2025, 1, 23),
      localMidnight(2025, 1, 30),
      localMidnight(2025, 2, 6),
      localMidnight(2025, 2, 13),
    ]);

    // Backfilling a nonexistent schedule should throw
    await expect(DBOS.backfillSchedule('nonexistent', everyMinStart, everyMinEnd)).rejects.toThrow(/not found/);
  });

  // ---------------------------------------------------------------------------
  // Backfill with timezone
  // ---------------------------------------------------------------------------
  const backfillTzUtcResults: { dates: Date[] } = { dates: [] };
  const backfillTzNyResults: { dates: Date[] } = { dates: [] };
  async function backfillTzUtcWf(scheduledDate: Date, _context: unknown) {
    backfillTzUtcResults.dates.push(scheduledDate);
    await Promise.resolve();
  }
  async function backfillTzNyWf(scheduledDate: Date, _context: unknown) {
    backfillTzNyResults.dates.push(scheduledDate);
    await Promise.resolve();
  }
  const regBackfillTzUtc = DBOS.registerWorkflow(backfillTzUtcWf, { name: 'backfillTzUtcWf' });
  const regBackfillTzNy = DBOS.registerWorkflow(backfillTzNyWf, { name: 'backfillTzNyWf' });

  test('backfill-with-timezone', async () => {
    backfillTzUtcResults.dates = [];
    backfillTzNyResults.dates = [];

    // Same cron (midnight daily), different timezones
    await DBOS.createSchedule({
      scheduleName: 'tz-utc',
      workflowFn: regBackfillTzUtc,
      schedule: '0 0 * * *',
      options: { cronTimezone: 'UTC' },
    });
    await DBOS.createSchedule({
      scheduleName: 'tz-ny',
      workflowFn: regBackfillTzNy,
      schedule: '0 0 * * *',
      options: { cronTimezone: 'America/New_York' },
    });
    // Pause both so the live scheduler doesn't interfere
    await DBOS.pauseSchedule('tz-utc');
    await DBOS.pauseSchedule('tz-ny');

    // Backfill a window that contains two UTC midnights and two NY midnights.
    // In winter, America/New_York is UTC-5.
    const start = new Date(Date.UTC(2024, 11, 31, 23, 0, 0)); // Dec 31 23:00 UTC
    const end = new Date(Date.UTC(2025, 0, 3, 0, 0, 0)); // Jan 3 00:00 UTC

    const handlesUtc = await DBOS.backfillSchedule('tz-utc', start, end);
    const handlesNy = await DBOS.backfillSchedule('tz-ny', start, end);

    for (const h of [...handlesUtc, ...handlesNy]) {
      await h.getResult();
    }

    // Only the backfilled runs: a live fire at a real midnight before the pause lands outside the window.
    const backfilled = (dates: Date[]) =>
      dates
        .map((d) => d.getTime())
        .filter((t) => t >= start.getTime() && t <= end.getTime())
        .sort((a, b) => a - b);

    // UTC schedule: midnight UTC on Jan 1 and Jan 2
    const utcTimes = backfilled(backfillTzUtcResults.dates);
    expect(utcTimes.length).toBe(2);
    const utc0 = new Date(utcTimes[0]);
    const utc1 = new Date(utcTimes[1]);
    expect(utc0.getUTCDate()).toBe(1);
    expect(utc0.getUTCHours()).toBe(0);
    expect(utc1.getUTCDate()).toBe(2);
    expect(utc1.getUTCHours()).toBe(0);

    // NY schedule: midnight Eastern = 05:00 UTC (winter), so Jan 1 05:00 UTC and Jan 2 05:00 UTC
    const nyTimes = backfilled(backfillTzNyResults.dates);
    expect(nyTimes.length).toBe(2);
    const ny0 = new Date(nyTimes[0]);
    const ny1 = new Date(nyTimes[1]);
    expect(ny0.getUTCHours()).toBe(5);
    expect(ny0.getUTCMinutes()).toBe(0);
    expect(ny1.getUTCHours()).toBe(5);
    expect(ny1.getUTCMinutes()).toBe(0);

    // The NY fires should be different instants from the UTC fires
    expect(nyTimes[0]).not.toBe(utcTimes[0]);
    expect(nyTimes[1]).not.toBe(utcTimes[1]);

    await DBOS.deleteSchedule('tz-utc');
    await DBOS.deleteSchedule('tz-ny');
  });

  // ---------------------------------------------------------------------------
  // Automatic backfill on restart
  // ---------------------------------------------------------------------------
  const autoBackfillResults: { dates: Date[] } = { dates: [] };
  async function autoBackfillWf(scheduledDate: Date, _context: unknown) {
    autoBackfillResults.dates.push(scheduledDate);
    await Promise.resolve();
  }
  const regAutoBackfillWf = DBOS.registerWorkflow(autoBackfillWf, { name: 'autoBackfillWf' });

  test('automatic-backfill-on-restart', async () => {
    autoBackfillResults.dates = [];

    // Create an hourly schedule with automatic_backfill enabled (won't fire naturally during test)
    await DBOS.createSchedule({
      scheduleName: 'backfill-restart',
      workflowFn: regAutoBackfillWf,
      schedule: '0 * * * *',
      options: { cronTimezone: 'UTC', automaticBackfill: true },
    });

    // Set lastFiredAt to 3 hours ago, simulating that the scheduler was down
    const threeHoursAgo = new Date(Date.now() - 3 * 60 * 60 * 1000);
    threeHoursAgo.setUTCMinutes(0, 0, 0);
    await DBOSExecutor.globalInstance!.systemDatabase.updateLastFiredAt(
      'backfill-restart',
      threeHoursAgo.toISOString(),
    );

    // Verify the schedule metadata reflects our changes
    const sched = await DBOS.getSchedule('backfill-restart');
    expect(sched).not.toBeNull();
    expect(sched!.automaticBackfill).toBe(true);
    expect(sched!.lastFiredAt).not.toBeNull();
    expect(new Date(sched!.lastFiredAt!).getTime()).toBe(threeHoursAgo.getTime());

    // Shutdown and relaunch — the scheduler should backfill on startup
    await DBOS.shutdown();
    await DBOS.launch();

    // Wait for the scheduler polling loop to pick up the schedule and backfill
    await retryUntilSuccess(() => {
      expect(autoBackfillResults.dates.length).toBeGreaterThanOrEqual(2);
    });

    // Verify the backfilled times are hourly slots between lastFiredAt and now
    const firedTimes = autoBackfillResults.dates.map((d) => d.getTime()).sort((a, b) => a - b);
    for (const t of firedTimes) {
      expect(t).toBeGreaterThan(threeHoursAgo.getTime());
      expect(t).toBeLessThanOrEqual(Date.now());
      // Hourly cron fires at minute 0
      expect(new Date(t).getUTCMinutes()).toBe(0);
    }

    await DBOS.deleteSchedule('backfill-restart');
  });

  // ---------------------------------------------------------------------------
  // Class-based workflows
  // ---------------------------------------------------------------------------
  class ScheduledClass {
    static counter = 0;
    static contexts: unknown[] = [];

    @DBOS.workflow()
    static async scheduledStaticWf(scheduledDate: Date, context: unknown) {
      ScheduledClass.counter++;
      ScheduledClass.contexts.push(context);
      await Promise.resolve();
    }
  }

  test('dynamic-scheduler-class-static-method', async () => {
    ScheduledClass.counter = 0;
    ScheduledClass.contexts = [];

    await DBOS.createSchedule({
      scheduleName: 'class-static-test',
      workflowFn: ScheduledClass.scheduledStaticWf,
      schedule: '* * * * * *',
      context: { from: 'static-class' },
    });

    await retryUntilSuccess(() => {
      expect(ScheduledClass.counter).toBeGreaterThanOrEqual(2);
    });

    for (const ctx of ScheduledClass.contexts) {
      expect(ctx).toEqual({ from: 'static-class' });
    }

    // Also verify trigger works with class static method
    const snapshot = ScheduledClass.counter;
    const handle = await DBOS.triggerSchedule('class-static-test');
    await handle.getResult();
    expect(ScheduledClass.counter).toBeGreaterThan(snapshot);

    await DBOS.deleteSchedule('class-static-test');
  });

  // Instance method on a ConfiguredInstance — should fail at createSchedule time
  class InstanceScheduleClass extends ConfiguredInstance {
    @DBOS.workflow()
    async instanceWf(_scheduledDate: Date, _context: unknown) {
      await Promise.resolve();
    }
  }

  const _inst = new InstanceScheduleClass('test-inst');

  test('dynamic-scheduler-instance-method-rejected', async () => {
    await expect(
      DBOS.createSchedule({
        scheduleName: 'instance-test',
        // eslint-disable-next-line @typescript-eslint/unbound-method
        workflowFn: _inst.instanceWf,
        schedule: '* * * * * *',
      }),
    ).rejects.toThrow(/instance method/i);
  });

  // ---------------------------------------------------------------------------
  // Client schedule tests
  // ---------------------------------------------------------------------------

  test('test_client_schedule_crud', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      await client.createSchedule({
        scheduleName: 'client-test',
        workflowName: 'myWorkflow',
        schedule: '* * * * *',
        context: { env: 'client' },
      });

      const schedules = await client.listSchedules();
      expect(schedules.length).toBe(1);
      expect(schedules[0].scheduleName).toBe('client-test');
      expect(schedules[0].workflowName).toBe('myWorkflow');
      expect(schedules[0].schedule).toBe('* * * * *');
      expect(schedules[0].context).toEqual({ env: 'client' });
      // Verify defaults for new fields
      expect(schedules[0].lastFiredAt).toBeNull();
      expect(schedules[0].automaticBackfill).toBe(false);
      expect(schedules[0].cronTimezone).toBeNull();

      const sched = await client.getSchedule('client-test');
      expect(sched).not.toBeNull();
      expect(sched!.scheduleName).toBe('client-test');
      expect(sched!.context).toEqual({ env: 'client' });

      expect(await client.getSchedule('nonexistent')).toBeNull();

      // Reject duplicate
      await expect(
        client.createSchedule({
          scheduleName: 'client-test',
          workflowName: 'myWorkflow',
          schedule: '0 0 * * *',
        }),
      ).rejects.toThrow(/already exists/);

      // Reject invalid cron
      await expect(
        client.createSchedule({
          scheduleName: 'bad',
          workflowName: 'myWorkflow',
          schedule: 'not a cron',
        }),
      ).rejects.toThrow();

      // Create with explicit schedule options
      await client.createSchedule({
        scheduleName: 'client-tz',
        workflowName: 'myWorkflow',
        schedule: '0 0 * * *',
        options: { cronTimezone: 'Europe/London', automaticBackfill: true },
      });
      const tzSched = await client.getSchedule('client-tz');
      expect(tzSched).not.toBeNull();
      expect(tzSched!.cronTimezone).toBe('Europe/London');
      expect(tzSched!.automaticBackfill).toBe(true);
      expect(tzSched!.lastFiredAt).toBeNull();

      // Reject invalid timezone
      await expect(
        client.createSchedule({
          scheduleName: 'bad-tz',
          workflowName: 'myWorkflow',
          schedule: '0 0 * * *',
          options: { cronTimezone: 'Not/A/Timezone' },
        }),
      ).rejects.toThrow(/Invalid timezone/);

      // Update in place: change the cadence and clear the timezone, preserving schedule id and other fields.
      const tzId = tzSched!.scheduleId;
      await client.updateSchedule('client-tz', { schedule: '*/15 * * * *', cronTimezone: null });
      const updatedTz = await client.getSchedule('client-tz');
      expect(updatedTz!.scheduleId).toBe(tzId);
      expect(updatedTz!.schedule).toBe('*/15 * * * *');
      expect(updatedTz!.cronTimezone).toBeNull();
      expect(updatedTz!.automaticBackfill).toBe(true);
      await expect(client.updateSchedule('nonexistent', { schedule: '* * * * *' })).rejects.toThrow(/not found/);

      // List with filters
      await client.createSchedule({
        scheduleName: 'client-other',
        workflowName: 'otherWorkflow',
        schedule: '0 0 * * *',
      });
      expect((await client.listSchedules({ status: 'ACTIVE' })).length).toBe(3);
      expect((await client.listSchedules({ workflowName: 'myWorkflow' })).length).toBe(2);
      expect((await client.listSchedules({ scheduleNamePrefix: 'client-t' })).length).toBe(2);

      // Delete
      await client.deleteSchedule('client-test');
      await client.deleteSchedule('client-tz');
      await client.deleteSchedule('client-other');
      expect((await client.listSchedules()).length).toBe(0);
    } finally {
      await client.destroy();
    }
  });

  test('test_client_apply_schedules', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      await client.applySchedules([
        { scheduleName: 'csched-a', workflowName: 'myWorkflow', schedule: '* * * * *', context: { region: 'us' } },
        {
          scheduleName: 'csched-b',
          workflowName: 'otherWorkflow',
          schedule: '0 0 * * *',
          automaticBackfill: true,
          cronTimezone: 'Europe/Rome',
        },
      ]);
      let schedules = await client.listSchedules();
      expect(schedules.length).toBe(2);
      let byName = Object.fromEntries(schedules.map((s) => [s.scheduleName, s]));
      expect(byName['csched-a'].automaticBackfill).toBe(false);
      expect(byName['csched-a'].cronTimezone).toBeNull();
      expect(byName['csched-b'].automaticBackfill).toBe(true);
      expect(byName['csched-b'].cronTimezone).toBe('Europe/Rome');

      // Replace csched-a, add csched-c
      await client.applySchedules([
        { scheduleName: 'csched-a', workflowName: 'myWorkflow', schedule: '0 * * * *', context: null },
        { scheduleName: 'csched-c', workflowName: 'otherWorkflow', schedule: '*/5 * * * *', context: [1, 2] },
      ]);
      schedules = await client.listSchedules();
      expect(schedules.length).toBe(3);
      byName = Object.fromEntries(schedules.map((s) => [s.scheduleName, s]));
      expect(byName['csched-a'].schedule).toBe('0 * * * *');
      expect(byName['csched-a'].context).toBeNull();
      expect(byName['csched-c'].context).toEqual([1, 2]);

      // Reject invalid cron
      await expect(
        client.applySchedules([{ scheduleName: 'bad', workflowName: 'myWorkflow', schedule: 'not a cron' }]),
      ).rejects.toThrow();

      // Clean up
      await client.deleteSchedule('csched-a');
      await client.deleteSchedule('csched-b');
      await client.deleteSchedule('csched-c');
    } finally {
      await client.destroy();
    }
  });

  // --- Client trigger/backfill workflows ---
  const clientTriggerResults: { dates: Date[]; contexts: unknown[] } = { dates: [], contexts: [] };
  async function clientTriggerWorkflow(scheduledDate: Date, context: unknown) {
    clientTriggerResults.dates.push(scheduledDate);
    clientTriggerResults.contexts.push(context);
    await Promise.resolve();
  }
  DBOS.registerWorkflow(clientTriggerWorkflow, { name: 'clientTriggerWorkflow' });

  const clientBackfillResults: { dates: Date[]; contexts: unknown[] } = { dates: [], contexts: [] };
  async function clientBackfillWorkflow(scheduledDate: Date, context: unknown) {
    clientBackfillResults.dates.push(scheduledDate);
    clientBackfillResults.contexts.push(context);
    await Promise.resolve();
  }
  DBOS.registerWorkflow(clientBackfillWorkflow, { name: 'clientBackfillWorkflow' });

  test('test_client_trigger_schedule', async () => {
    clientTriggerResults.dates = [];
    clientTriggerResults.contexts = [];

    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      await client.createSchedule({
        scheduleName: 'client-trigger',
        workflowName: 'clientTriggerWorkflow',
        schedule: dailyAwayFromNow(),
        context: { source: 'client-trigger' },
      });

      const before = new Date();
      const handle = await client.triggerSchedule('client-trigger');
      await handle.getResult();

      expect(clientTriggerResults.dates.length).toBe(1);
      expect(clientTriggerResults.dates[0].getTime()).toBeGreaterThanOrEqual(before.getTime() - 1000);
      expect(clientTriggerResults.contexts[0]).toEqual({ source: 'client-trigger' });

      // Trigger again
      const handle2 = await client.triggerSchedule('client-trigger');
      await handle2.getResult();
      expect(clientTriggerResults.dates.length).toBe(2);

      // Nonexistent schedule
      await expect(client.triggerSchedule('nonexistent')).rejects.toThrow(/not found/);

      await client.deleteSchedule('client-trigger');
    } finally {
      await client.destroy();
    }
  });

  test('test_client_backfill_schedule', async () => {
    clientBackfillResults.dates = [];
    clientBackfillResults.contexts = [];

    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      await client.createSchedule({
        scheduleName: 'client-backfill',
        workflowName: 'clientBackfillWorkflow',
        schedule: '* * * * *',
        context: { source: 'client-backfill' },
      });

      const end = new Date();
      end.setMilliseconds(0);
      const start = new Date(end.getTime() - 5 * 60 * 1000);

      const handles = await client.backfillSchedule('client-backfill', start, end);
      expect(handles.length).toBeGreaterThanOrEqual(4);
      expect(handles.length).toBeLessThanOrEqual(5);

      for (const h of handles) {
        await h.getResult();
      }

      expect(clientBackfillResults.dates.length).toBe(handles.length);
      for (const ctx of clientBackfillResults.contexts) {
        expect(ctx).toEqual({ source: 'client-backfill' });
      }
      for (const d of clientBackfillResults.dates) {
        expect(d.getTime()).toBeGreaterThanOrEqual(start.getTime());
        expect(d.getTime()).toBeLessThan(end.getTime());
      }

      await expect(client.backfillSchedule('nonexistent', start, end)).rejects.toThrow(/not found/);

      await client.deleteSchedule('client-backfill');
    } finally {
      await client.destroy();
    }
  });

  test('test_client_pause_resume_schedule', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      await client.createSchedule({
        scheduleName: 'client-pause',
        workflowName: 'myWorkflow',
        schedule: '* * * * *',
      });

      const sched = await client.getSchedule('client-pause');
      expect(sched!.status).toBe('ACTIVE');

      await client.pauseSchedule('client-pause');
      const paused = await client.getSchedule('client-pause');
      expect(paused!.status).toBe('PAUSED');

      await client.resumeSchedule('client-pause');
      const resumed = await client.getSchedule('client-pause');
      expect(resumed!.status).toBe('ACTIVE');

      await client.deleteSchedule('client-pause');
    } finally {
      await client.destroy();
    }
  });

  // ---------------------------------------------------------------------------
  // schedule-with-queue-name
  // ---------------------------------------------------------------------------

  const queuedReceived: unknown[] = [];
  async function queuedWorkflow(_scheduledDate: Date, context: unknown) {
    const status = await DBOS.getWorkflowStatus(DBOS.workflowID!);
    expect(status).toBeDefined();
    expect(status!.queueName).toBe('scheduler-test-queue');
    queuedReceived.push(context);
  }
  const regQueuedWf = DBOS.registerWorkflow(queuedWorkflow, { name: 'queuedWorkflow' });

  test('schedule-with-queue-name', async () => {
    queuedReceived.length = 0;
    await DBOS.registerQueue('scheduler-test-queue', { onConflict: 'always_update' });

    // Create a schedule with a valid queue name
    await DBOS.createSchedule({
      scheduleName: 'queued-schedule',
      workflowFn: regQueuedWf,
      schedule: '* * * * * *',
      context: { queued: true },
      options: { queueName: 'scheduler-test-queue' },
    });

    // Verify queue_name is stored via get and list
    const sched = await DBOS.getSchedule('queued-schedule');
    expect(sched).not.toBeNull();
    expect(sched!.queueName).toBe('scheduler-test-queue');
    const schedules = await DBOS.listSchedules();
    expect(schedules.length).toBe(1);
    expect(schedules[0].queueName).toBe('scheduler-test-queue');

    // Verify the schedule fires and workflows land on the specified queue
    await retryUntilSuccess(() => {
      expect(queuedReceived.length).toBeGreaterThanOrEqual(2);
      expect(queuedReceived.every((c) => (c as { queued: boolean }).queued === true)).toBe(true);
    });

    // Trigger also uses the queue
    const countBefore = queuedReceived.length;
    const handle = await DBOS.triggerSchedule('queued-schedule');
    await handle.getResult();
    expect(queuedReceived.length).toBeGreaterThan(countBefore);

    await DBOS.deleteSchedule('queued-schedule');

    // Schedule without queue_name should have null
    await DBOS.createSchedule({
      scheduleName: 'no-queue-schedule',
      workflowFn: regQueuedWf,
      schedule: '0 0 * * *',
    });
    const noQueueSched = await DBOS.getSchedule('no-queue-schedule');
    expect(noQueueSched).not.toBeNull();
    expect(noQueueSched!.queueName).toBeNull();
    await DBOS.deleteSchedule('no-queue-schedule');
  });

  // ---------------------------------------------------------------------------
  // schedule-with-database-backed-queue
  // ---------------------------------------------------------------------------

  const dbQueuedReceived: unknown[] = [];
  async function dbQueuedWorkflow(_scheduledDate: Date, context: unknown) {
    const status = await DBOS.getWorkflowStatus(DBOS.workflowID!);
    expect(status).toBeDefined();
    expect(status!.queueName).toBe('db-scheduler-queue');
    dbQueuedReceived.push(context);
  }
  const regDbQueuedWf = DBOS.registerWorkflow(dbQueuedWorkflow, { name: 'dbQueuedWorkflow' });

  test('schedule-with-database-backed-queue', async () => {
    dbQueuedReceived.length = 0;

    // Register a database-backed queue. The supervisor loop will discover it
    // and start a worker shortly after launch.
    await DBOS.registerQueue('db-scheduler-queue', { concurrency: 2 });

    try {
      await DBOS.createSchedule({
        scheduleName: 'db-queued-schedule',
        workflowFn: regDbQueuedWf,
        schedule: '* * * * * *',
        context: { dbQueued: true },
        options: { queueName: 'db-scheduler-queue' },
      });

      // Workflows fire and land on the database-backed queue
      await retryUntilSuccess(() => {
        expect(dbQueuedReceived.length).toBeGreaterThanOrEqual(2);
        expect(dbQueuedReceived.every((c) => (c as { dbQueued: boolean }).dbQueued === true)).toBe(true);
      });
    } finally {
      await DBOS.deleteSchedule('db-queued-schedule').catch(() => {});
      await DBOS.deleteQueue('db-scheduler-queue').catch(() => {});
    }
  });

  // ---------------------------------------------------------------------------
  // one-loop scheduler
  // ---------------------------------------------------------------------------

  const loopTickWf = DBOS.registerWorkflow(async (_scheduledDate: Date, _context: unknown) => Promise.resolve(), {
    name: 'loopTickWorkflow',
  });
  let drainRelease = new Event();
  const drainBlockedWf = DBOS.registerWorkflow(() => drainRelease.wait(), { name: 'drainBlockedWorkflow' });

  /** Another process's handle on this application's system database. */
  function peerSysDb(): SystemDatabase {
    const local = DBOSExecutor.globalInstance!.systemDatabase;
    return createSystemDatabase({
      systemDatabaseUrl: config.systemDatabaseUrl!,
      logger: new GlobalLogger(),
      serializer: DBOSExecutor.globalInstance!.serializer,
      schemaName: local.schemaName,
      useListenNotify: false,
      appName: local.appName,
      sharding: config.sharding,
    });
  }

  /** A scheduler on `sysdb`, as another process would run it. */
  function peerScheduler(sysdb: SystemDatabase): Scheduler {
    const quiet = new GlobalLogger();
    jest.spyOn(quiet, 'warn').mockImplementation(() => {});
    return new Scheduler(sysdb, DBOSExecutor.globalInstance!.serializer, quiet);
  }

  /** Wrap `sysdb`'s batch enqueue, calling `onBatch` with each batch's statuses before it runs. */
  function onEnqueue(sysdb: SystemDatabase, onBatch: (statuses: WorkflowStatusInternal[]) => void) {
    const enqueue = sysdb.enqueueScheduledWorkflows.bind(sysdb);
    return jest.spyOn(sysdb, 'enqueueScheduledWorkflows').mockImplementation((statuses, firedAt) => {
      onBatch(statuses);
      return enqueue(statuses, firedAt);
    });
  }

  test('many-schedules-fire-from-one-loop', async () => {
    const names = Array.from({ length: 100 }, (_, i) => `many-${i}`);
    await DBOS.applySchedules(
      names.map((scheduleName) => ({ scheduleName, workflowFn: loopTickWf, schedule: '* * * * * *' })),
    );
    await retryUntilSuccess(async () => {
      const fired = await DBOS.listWorkflows({ scheduleName: names, loadInput: false, loadOutput: false });
      expect(new Set(fired.map((w) => w.scheduleName))).toEqual(new Set(names));
    });
  });

  test('broken-schedules-do-not-stop-healthy-ones', async () => {
    const executor = DBOSExecutor.globalInstance!;
    // "poison" fails every enqueue; "stale" has a context that can't be loaded.
    const sysdb = executor.systemDatabase;
    const enqueue = sysdb.enqueueScheduledWorkflows.bind(sysdb);
    const poisoned = jest
      .spyOn(sysdb, 'enqueueScheduledWorkflows')
      .mockImplementation((statuses, firedAt) =>
        statuses.some((s) => s.scheduleName === 'poison')
          ? Promise.reject(new Error('poisoned tick'))
          : enqueue(statuses, firedAt),
      );
    let broken = true;
    const parse = executor.serializer.parse.bind(executor.serializer);
    const stale = jest.spyOn(executor.serializer, 'parse').mockImplementation((text) => {
      if (broken && typeof text === 'string' && text.includes('stale-region')) {
        throw new Error("context can't be loaded");
      }
      return parse(text);
    });
    try {
      await DBOS.applySchedules([
        { scheduleName: 'healthy', workflowFn: loopTickWf, schedule: '* * * * * *' },
        { scheduleName: 'poison', workflowFn: loopTickWf, schedule: '* * * * * *' },
        { scheduleName: 'stale', workflowFn: loopTickWf, schedule: '* * * * * *', context: { region: 'stale-region' } },
      ]);
      await retryUntilSuccess(async () => {
        expect((await DBOS.listWorkflows({ scheduleName: 'healthy' })).length).toBeGreaterThanOrEqual(2);
      });
      expect(await DBOS.listWorkflows({ scheduleName: 'poison' })).toEqual([]);
      expect(await DBOS.listWorkflows({ scheduleName: 'stale' })).toEqual([]);
      expect((await DBOS.getSchedule('poison'))?.lastFiredAt).toBeNull();

      // Once its context loads, the stale schedule starts firing with no definition change.
      broken = false;
      await retryUntilSuccess(async () => {
        expect((await DBOS.listWorkflows({ scheduleName: 'stale' })).length).toBeGreaterThanOrEqual(1);
      });
    } finally {
      poisoned.mockRestore();
      stale.mockRestore();
    }
  });

  test('only-the-lease-holder-fires-and-a-taker-fires-what-it-missed', async () => {
    // A second process's scheduler fires nothing while this one holds the lease; taking over after an outage, it fires every tick missed and none a poll showed fired.
    const executor = DBOSExecutor.globalInstance!;
    const peer = peerSysDb();
    const prefix = 'sched-lease-ticks-';
    // [process, scheduled time, wall-clock time of the attempt]
    const attempts: Array<[string, number, number]> = [];
    const record = (name: string) => (statuses: WorkflowStatusInternal[]) => {
      for (const status of statuses) {
        if (status.workflowUUID.startsWith(prefix)) {
          attempts.push([name, Date.parse(status.workflowUUID.slice(prefix.length)), Date.now()]);
        }
      }
    };
    onEnqueue(executor.systemDatabase, record('local'));
    onEnqueue(peer, record('peer'));
    let peerLeads = false;
    const peerStop = new AbortController();
    const peerLoop = schedulerLoop(peerStop.signal, peerScheduler(peer), 1000, () => peerLeads);
    try {
      await DBOS.createSchedule({ scheduleName: 'lease-ticks', workflowFn: loopTickWf, schedule: '* * * * * *' });
      await retryUntilSuccess(() => {
        expect(executor.backgroundLease.held()).toBe(true);
        expect(attempts.filter(([name]) => name === 'local').length).toBeGreaterThanOrEqual(4);
      });
      expect(attempts.filter(([name]) => name === 'peer')).toEqual([]);

      // This process stops its background jobs and scheduler, giving up the lease.
      await executor.stopBackgroundJobs();
      expect(executor.backgroundLease.held()).toBe(false);
      const lostAt = Date.now();
      const localLast = Math.max(...attempts.filter(([name]) => name === 'local').map(([, at]) => at));
      // An outage: nobody fires for a while, then the peer takes over.
      await sleepms(5000);
      peerLeads = true;

      await retryUntilSuccess(() => {
        expect(attempts.some(([name, at]) => name === 'peer' && at > lostAt + 6000)).toBe(true);
      });
      expect(attempts.filter(([name, , when]) => name === 'local' && when > lostAt)).toEqual([]);
      // The peer's polls showed local's ticks fired, so it fired only those after them.
      expect(Math.min(...attempts.filter(([name]) => name === 'peer').map(([, at]) => at))).toBeGreaterThan(localLast);
      const fired = (await DBOS.listWorkflows({ scheduleName: 'lease-ticks' }))
        .map((w) => Date.parse(w.workflowID.slice(prefix.length)))
        .sort((a, b) => a - b);
      expect(fired).toEqual(fired.map((_, i) => fired[0] + i * 1000));
    } finally {
      peerStop.abort();
      await peerLoop;
      await peer.destroy();
    }
  }, 60_000);

  test('a-holder-losing-the-lease-mid-pass-fires-the-rest', async () => {
    // The lease is checked once per pass, so a holder losing it mid-pass still fires every tick that pass took.
    const executor = DBOSExecutor.globalInstance!;
    // This process stops firing, so the peer alone fires.
    await executor.stopBackgroundJobs();
    const peer = peerSysDb();
    const batchSize = schedulerConfig.fireBatchSize;
    schedulerConfig.fireBatchSize = 1;
    let leads = true;
    const batches: string[] = [];
    onEnqueue(peer, (statuses) => {
      batches.push(...statuses.map((s) => s.workflowUUID));
      leads = false;
    });
    const names = [0, 1, 2].map((i) => `mid-pass-${i}`);
    for (const scheduleName of names) {
      await DBOS.createSchedule({ scheduleName, workflowFn: loopTickWf, schedule: '* * * * * *' });
    }
    const stop = new AbortController();
    let loop: Promise<void> | undefined;
    try {
      // Away from a second boundary, so the peer's first poll arms all three for one tick.
      await retryUntilSuccess(() => {
        expect(Date.now() % 1000).toBeGreaterThan(100);
        expect(Date.now() % 1000).toBeLessThan(600);
      });
      loop = schedulerLoop(stop.signal, peerScheduler(peer), 1000, () => leads);
      await retryUntilSuccess(() => expect(batches.length).toBeGreaterThanOrEqual(3));
      // One batch per schedule, all for the same tick, though the lease went after the first.
      const ticks = names.map((name) =>
        batches
          .slice(0, 3)
          .filter((id) => id.startsWith(`sched-${name}-`))
          .map((id) => id.slice(`sched-${name}-`.length)),
      );
      expect(ticks.map((t) => t.length)).toEqual([1, 1, 1]);
      expect(new Set(ticks.map((t) => t[0])).size).toBe(1);
    } finally {
      schedulerConfig.fireBatchSize = batchSize;
      stop.abort();
      await loop;
      await peer.destroy();
    }
  });

  test('schedules-fire-through-the-shutdown-drain', async () => {
    // A process draining at shutdown keeps firing, as it still holds the lock others wait on.
    const executor = DBOSExecutor.globalInstance!;
    const attempts: number[] = [];
    onEnqueue(executor.systemDatabase, () => attempts.push(Date.now()));
    await DBOS.createSchedule({ scheduleName: 'drain-ticks', workflowFn: loopTickWf, schedule: '* * * * * *' });
    await retryUntilSuccess(() => expect(attempts.length).toBeGreaterThan(0));

    drainRelease = new Event();
    // Released inside the drain, so the workflow finishes before shutdown returns.
    await DBOS.startWorkflow(drainBlockedWf)();
    const started = Date.now();
    const timer = setTimeout(() => drainRelease.set(), 3000);
    try {
      await DBOS.shutdown({ workflowCompletionTimeoutMS: 6000 });
    } finally {
      clearTimeout(timer);
      drainRelease.set();
    }
    expect(attempts.some((at) => at > started + 2000)).toBe(true);
  });

  test('a-starting-scheduler-arms-from-the-last-fired-tick', async () => {
    // A scheduler's first poll arms each schedule after its last fired tick, back at most the startup look-back, so a tick missed while its leader died still fires; later arms start now.
    const executor = DBOSExecutor.globalInstance!;
    // This process stops firing, so nothing else stamps these schedules.
    await executor.stopBackgroundJobs();
    const sysdb = executor.systemDatabase;
    const now = Math.floor(Date.now() / 1000) * 1000;
    const create = async (scheduleName: string, lastFired: number) => {
      await DBOS.createSchedule({ scheduleName, workflowFn: loopTickWf, schedule: '* * * * * *' });
      await sysdb.updateLastFiredAt(scheduleName, new Date(lastFired).toISOString());
    };
    await create('lookback-recent', now - 5000);
    await create('lookback-stale', now - 3_600_000);
    const scheduler = peerScheduler(sysdb);
    await scheduler.poll();
    const armed = async (name: string) => scheduler.entries.get((await sysdb.getSchedule(name))!.scheduleId)!.nextTime;

    // The tick after the last fired one, though it is already due.
    expect(await armed('lookback-recent')).toBe(now - 4000);
    // Back no further than the look-back.
    const stale = await armed('lookback-stale');
    expect(stale).toBeGreaterThan(now - (schedulerConfig.startupLookbackMs + 2000));
    expect(stale).toBeLessThan(now - 20_000);
    // Armed on a later poll, as on a create or resume: from now.
    await create('lookback-later', now - 5000);
    await scheduler.poll();
    expect(await armed('lookback-later')).toBeGreaterThan(now);
  });

  test('a-stopping-scheduler-leaves-the-rest-of-its-pass-due', async () => {
    // Firing stops between batches once stopping, leaving the rest of the pass due and unstamped for the process that takes over.
    const executor = DBOSExecutor.globalInstance!;
    // This process stops firing, so only the peer's scheduler fires and stamps.
    await executor.stopBackgroundJobs();
    const peer = peerSysDb();
    const batchSize = schedulerConfig.fireBatchSize;
    schedulerConfig.fireBatchSize = 1;
    const stop = new AbortController();
    const batches: string[] = [];
    onEnqueue(peer, (statuses) => {
      batches.push(...statuses.map((s) => s.workflowUUID));
      stop.abort();
    });
    const names = [0, 1, 2].map((i) => `stop-pass-${i}`);
    for (const scheduleName of names) {
      await DBOS.createSchedule({ scheduleName, workflowFn: loopTickWf, schedule: '* * * * * *' });
    }
    try {
      const scheduler = peerScheduler(peer);
      await scheduler.poll();
      await retryUntilSuccess(() => {
        for (const entry of scheduler.entries.values()) {
          expect(entry.nextTime).toBeLessThanOrEqual(Date.now());
        }
      });
      await scheduler.fireDue(stop.signal);
      expect(batches.length).toBe(1);
      expect(scheduler.heap.size).toBe(3);
      const unstamped: string[] = [];
      for (const name of names) {
        if ((await peer.getSchedule(name))?.lastFiredAt === null) unstamped.push(name);
      }
      expect(unstamped.length).toBe(2);
    } finally {
      schedulerConfig.fireBatchSize = batchSize;
      await peer.destroy();
    }
  });

  // ---------------------------------------------------------------------------
  // lost-shard-keys
  // ---------------------------------------------------------------------------

  const tickedWf = DBOS.registerWorkflow(async (_scheduledDate: Date, _context: unknown) => Promise.resolve(), {
    name: 'tickedWorkflow',
  });

  // The sharded run's lost-key check sees DBOS's own loops, so a schedule that drops its key fails a test.
  (usingSharding() ? test : test.skip)('a-key-lost-on-the-scheduler-loop-is-reported', async () => {
    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    const listSchedules = sysdb.listSchedules.bind(sysdb);
    // The scheduler arms each schedule from what it lists, here with no key.
    const keyless = jest
      .spyOn(sysdb, 'listSchedules')
      .mockImplementation(async (...args) =>
        (await listSchedules(...args)).map((sched) => ({ ...sched, shardKey: undefined })),
      );
    try {
      await DBOS.createSchedule({ scheduleName: 'keyless', workflowFn: tickedWf, schedule: '* * * * * *' });
      await retryUntilSuccess(() => {
        // The canary reports only service-path fallbacks, so this is the scheduler's own write.
        expect(lostShardKeys().some((lost) => lost.includes('sched-keyless-'))).toBe(true);
      });
      // Stop the schedule before forgiving what it reported.
      await DBOS.shutdown();
    } finally {
      keyless.mockRestore();
    }
    lostShardKeys().length = 0;
  });
});

describe('schedule-loop-signature', () => {
  test('signature-reacts-to-definition-fields-only', () => {
    const base: WorkflowScheduleInternal = {
      scheduleId: 'id-1',
      scheduleName: 'sig',
      workflowName: 'wf',
      workflowClassName: '',
      schedule: '* * * * *',
      status: 'ACTIVE',
      context: 'ctx',
      lastFiredAt: null,
      automaticBackfill: false,
      cronTimezone: null,
      queueName: null,
      applicationName: 'app-a',
      shardKey: undefined,
    };
    const sig = scheduleSignature(base);

    // Identity, lifecycle and runtime fields leave a running loop alone.
    const unchanged: Partial<WorkflowScheduleInternal>[] = [
      { scheduleId: 'id-2' },
      { status: 'PAUSED' },
      { lastFiredAt: '2020-01-01T00:00:00+00:00' },
      { automaticBackfill: true },
      // Ownership, not definition: re-owning a schedule must not restart its loop.
      { applicationName: 'app-b' },
    ];
    for (const change of unchanged) {
      expect(scheduleSignature({ ...base, ...change })).toBe(sig);
    }

    // Definition fields restart it.
    const changed: Partial<WorkflowScheduleInternal>[] = [
      { workflowName: 'wf2' },
      { workflowClassName: 'SomeClass' },
      { schedule: '0 * * * *' },
      { context: 'ctx2' },
      { cronTimezone: 'America/Los_Angeles' },
      { queueName: 'q' },
      { shardKey: 'tenant-a' },
    ];
    for (const change of changed) {
      expect(scheduleSignature({ ...base, ...change })).not.toBe(sig);
    }
  });
});
