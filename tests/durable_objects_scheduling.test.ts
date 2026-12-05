import { randomUUID } from 'node:crypto';
import { Client } from 'pg';
import { ConfiguredInstance, DBOS, DBOSClient, DBOSConfig, Debouncer, DebouncerClient, DurableObject } from '../src';
import { debounceDeduplicationID } from '../src/debouncer';
import { getClientConfig } from '../src/utils';
import {
  describeUnlessSharded,
  Event,
  generateDBOSTestConfig,
  redispatchWorkflowById,
  retryUntilSuccess,
  setUpDBOSTestSysDb,
} from './helpers';

@DBOS.durableObject('Ticker')
class Ticker extends DurableObject {
  @DBOS.workflow()
  async tick(_scheduledAt: Date, context: unknown): Promise<void> {
    await this.state.set('context', context);
  }
}

const busyStarted = new Event();
const busyRelease = new Event();

@DBOS.durableObject('Typist')
class Typist extends DurableObject {
  @DBOS.workflow()
  async typed(text: string): Promise<string> {
    return Promise.resolve(`${this.objectID}:${text}`);
  }

  @DBOS.workflow()
  async busy(): Promise<void> {
    busyStarted.set();
    await busyRelease.wait();
  }
}

class Tally extends ConfiguredInstance {
  @DBOS.workflow()
  async add(x: number): Promise<string> {
    return Promise.resolve(`${this.name}:${x}`);
  }
}
const tallyA = new Tally('tally-a');
const tallyB = new Tally('tally-b');

// Unbound, as a schedule or debouncer takes its object separately.
// eslint-disable-next-line @typescript-eslint/unbound-method
const tick = Ticker.prototype.tick;
// eslint-disable-next-line @typescript-eslint/unbound-method
const typed = Typist.prototype.typed;
// eslint-disable-next-line @typescript-eslint/unbound-method
const add = Tally.prototype.add;

const plainScheduled = DBOS.registerWorkflow(async (_at: Date, _ctx: unknown) => Promise.resolve(), {
  name: 'plainScheduled',
});
const partitioned = DBOS.registerWorkflow(async (x: number) => Promise.resolve(x), { name: 'partitionedDebounced' });
const blockStarted: Record<string, Event> = { a1: new Event(), a2: new Event(), b1: new Event() };
const blockRelease = new Event();
const blocking = DBOS.registerWorkflow(
  async (tag: string) => {
    blockStarted[tag].set();
    await blockRelease.wait();
    return tag;
  },
  { name: 'blockingDebounced' },
);
const debouncedSender = DBOS.registerWorkflow(
  async (text: string) => {
    const debouncer = new Debouncer({
      workflow: typed,
      target: Typist.ref('r'),
      startWorkflowParams: { queueName: 'dos_mailbox', enqueueOptions: { queuePartitionKey: 'r' } },
    });
    return (await debouncer.debounce('k', 2000, text)).workflowID;
  },
  { name: 'debouncedSender' },
);

describe('debounce deduplication IDs', () => {
  test('are pinned literally', () => {
    expect(debounceDeduplicationID('', 'wf', 'k', {})).toBe('.wf-k');
    expect(debounceDeduplicationID('C', 'wf', 'k', {})).toBe('C.wf-k');
    expect(debounceDeduplicationID('', 'wf', 'k', { queuePartitionKey: 'p' })).toBe('.wf-["p",null,null,null,"k"]');
    expect(debounceDeduplicationID('Tally', 'add', 'k-1', { workflowConfigName: 'c' })).toBe(
      'Tally.add-[null,"c",null,null,"k-1"]',
    );
    expect(
      debounceDeduplicationID('', 'typed', 'k"é', { queuePartitionKey: 'a-1', objectName: 'Typist', objectID: 'x\n' }),
    ).toBe('.typed-["a-1",null,"Typist","x\\n","k\\"é"]');
  });
});

describeUnlessSharded('durable objects on a sharded system database', () => {
  test('are refused at launch', async () => {
    // Refused before the sharded database or the enterprise package is touched.
    DBOS.setConfig({ ...generateDBOSTestConfig(), sharding: true });
    await expect(DBOS.launch()).rejects.toThrow(/not supported on a sharded system database: .*Ticker/);
    expect(DBOS.isInitialized()).toBe(false);
  });
});

describeUnlessSharded('durable object schedules and debouncing', () => {
  let config: DBOSConfig;
  const mailbox = 'dos_mailbox';
  const plain = 'dos_plain';

  beforeAll(async () => {
    config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
    await DBOS.launch();
    await DBOS.registerQueue(mailbox, {
      partitionConcurrency: 1,
      minPollingIntervalMs: 100,
      onConflict: 'always_update',
    });
    await DBOS.registerQueue(plain, { minPollingIntervalMs: 100, onConflict: 'always_update' });
  });

  afterAll(async () => {
    await DBOS.shutdown();
  });

  test('a schedule targets an object method', async () => {
    const ticker = Ticker.ref('t1');
    await expect(
      DBOS.createSchedule({ scheduleName: 'unbound', workflowFn: tick, schedule: '* * * * * *' }),
    ).rejects.toThrow(/without an object/);
    await expect(
      DBOS.createSchedule({
        scheduleName: 'not-a-method',
        workflowFn: plainScheduled,
        object: ticker,
        schedule: '* * * * * *',
      }),
    ).rejects.toThrow(/not a workflow method of that object/);
    await expect(
      DBOS.createSchedule({
        scheduleName: 'no-key',
        workflowFn: tick,
        object: ticker,
        schedule: '* * * * * *',
        options: { queueName: mailbox },
      }),
    ).rejects.toThrow(/needs a queuePartitionKey/);
    await expect(
      DBOS.createSchedule({
        scheduleName: 'no-queue',
        workflowFn: tick,
        object: ticker,
        schedule: '* * * * * *',
        options: { queuePartitionKey: 't1' },
      }),
    ).rejects.toThrow(/requires a queueName/);

    await DBOS.createSchedule({
      scheduleName: 'ticker-t1',
      workflowFn: tick,
      object: ticker,
      schedule: '* * * * * *',
      context: 'ctx',
      options: { queueName: mailbox, queuePartitionKey: 't1' },
    });
    expect(await DBOS.getSchedule('ticker-t1')).toMatchObject({
      workflowName: 'tick',
      workflowClassName: '',
      objectName: 'Ticker',
      objectID: 't1',
      queuePartitionKey: 't1',
    });
    // Ticks run on the object, in its partition.
    await retryUntilSuccess(async () => {
      expect(await ticker.state.get('context')).toBe('ctx');
      const runs = await DBOS.listWorkflows({ objectName: 'Ticker', objectID: 't1' });
      expect(runs.length).toBeGreaterThan(0);
      expect(runs[0]).toMatchObject({ queuePartitionKey: 't1', queueName: mailbox });
    });
    const triggered = await DBOS.triggerSchedule('ticker-t1');
    await triggered.getResult();
    expect(await triggered.getStatus()).toMatchObject({
      objectName: 'Ticker',
      objectID: 't1',
      queuePartitionKey: 't1',
    });
    await DBOS.deleteSchedule('ticker-t1');

    // Retargeting a schedule re-arms it on the new object.
    const apply = (objectID: string) =>
      DBOS.applySchedules([
        {
          scheduleName: 'ticker-apply',
          workflowFn: tick,
          object: Ticker.ref(objectID),
          schedule: '* * * * * *',
          context: objectID,
          queueName: mailbox,
          queuePartitionKey: objectID,
        },
      ]);
    await apply('t2');
    await retryUntilSuccess(async () => {
      expect(await Ticker.ref('t2').state.get('context')).toBe('t2');
    });
    await apply('t3');
    await retryUntilSuccess(async () => {
      expect(await Ticker.ref('t3').state.get('context')).toBe('t3');
    });
    await DBOS.deleteSchedule('ticker-apply');
  }, 60000);

  test('client schedules check the object and partition key', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      const base = { workflowName: 'tick', schedule: '0 0 1 1 *' };
      await expect(client.createSchedule({ ...base, scheduleName: 'c-half', objectName: 'Ticker' })).rejects.toThrow(
        /together/,
      );
      await expect(
        client.createSchedule({
          ...base,
          scheduleName: 'c-class',
          objectName: 'Ticker',
          objectID: 'c1',
          workflowClassName: 'X',
        }),
      ).rejects.toThrow(/cannot be combined/);
      await expect(
        client.createSchedule({
          ...base,
          scheduleName: 'c-no-key',
          objectName: 'Ticker',
          objectID: 'c1',
          options: { queueName: mailbox },
        }),
      ).rejects.toThrow(/needs a queuePartitionKey/);
      await expect(
        client.applySchedules([
          { ...base, scheduleName: 'c-apply-no-key', objectName: 'Ticker', objectID: 'c1', queueName: mailbox },
        ]),
      ).rejects.toThrow(/needs a queuePartitionKey/);
      await client.createSchedule({
        ...base,
        scheduleName: 'c-ok',
        objectName: 'Ticker',
        objectID: 'c1',
        options: { queueName: mailbox, queuePartitionKey: 'c1' },
      });
      expect(await client.getSchedule('c-ok')).toMatchObject({
        objectName: 'Ticker',
        objectID: 'c1',
        queuePartitionKey: 'c1',
      });
      await client.deleteSchedule('c-ok');
    } finally {
      await client.destroy();
    }
  });

  test('debounces on a partitioned queue', async () => {
    const on = (partition?: string, queueName: string = mailbox) =>
      new Debouncer({
        workflow: partitioned,
        startWorkflowParams: { queueName, enqueueOptions: { queuePartitionKey: partition } },
      });
    // The same key coalesces within a partition and stays separate across partitions.
    const a1 = await on('a').debounce('k', 2000, 1);
    const a2 = await on('a').debounce('k', 2000, 2);
    const b1 = await on('b').debounce('k', 2000, 3);
    expect(a2.workflowID).toBe(a1.workflowID);
    expect(b1.workflowID).not.toBe(a1.workflowID);
    expect([await a1.getResult(), await b1.getResult()]).toEqual([2, 3]);
    expect((await a1.getStatus())?.queuePartitionKey).toBe('a');
    expect((await b1.getStatus())?.queuePartitionKey).toBe('b');

    // A partitioned queue needs a key, in-process and through the client.
    await expect(on(undefined).debounce('k', 2000, 4)).rejects.toThrow(/is partitioned/);
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      const clientOn = (partition?: string) =>
        new DebouncerClient(client, {
          workflowName: 'partitionedDebounced',
          startWorkflowParams: { queueName: mailbox, enqueueOptions: { queuePartitionKey: partition } },
        });
      await expect(clientOn(undefined).debounce('k', 2000, 4)).rejects.toThrow(/is partitioned/);
      const c1 = await clientOn('a').debounce('kc', 2000, 5);
      const c2 = await clientOn('a').debounce('kc', 2000, 6);
      expect(c2.workflowID).toBe(c1.workflowID);
      expect(await c1.getResult()).toBe(6);
    } finally {
      await client.destroy();
    }

    // On a plain queue, a key only scopes the debounce.
    const p1 = await on('p1', plain).debounce('k', 2000, 7);
    const p2 = await on('p2', plain).debounce('k', 2000, 8);
    expect(p1.workflowID).not.toBe(p2.workflowID);
    expect([await p1.getResult(), await p2.getResult()]).toEqual([7, 8]);
  }, 60000);

  test('debounced runs respect partition limits', async () => {
    const on = (partition: string) =>
      new Debouncer({
        workflow: blocking,
        startWorkflowParams: { queueName: mailbox, enqueueOptions: { queuePartitionKey: partition } },
      });
    const handles = {
      a1: await on('pa').debounce('k1', 100, 'a1'),
      a2: await on('pa').debounce('k2', 100, 'a2'),
      b1: await on('pb').debounce('k1', 100, 'b1'),
    };
    // Once promoted, partition pa runs one debounced workflow at a time, alongside pb.
    await blockStarted.b1.wait();
    await retryUntilSuccess(async () => {
      const statuses = [(await handles.a1.getStatus())?.status, (await handles.a2.getStatus())?.status].sort();
      expect(statuses).toEqual(['ENQUEUED', 'PENDING']);
    });
    blockRelease.set();
    expect([await handles.a1.getResult(), await handles.a2.getResult(), await handles.b1.getResult()]).toEqual([
      'a1',
      'a2',
      'b1',
    ]);
  }, 60000);

  test('debounces configured instance methods', async () => {
    expect(() => new Debouncer({ workflow: add })).toThrow(/without a target/);
    const a = new Debouncer({ workflow: add, target: tallyA });
    const b = new Debouncer({ workflow: add, target: tallyB });
    const a1 = await a.debounce('k', 2000, 1);
    const a2 = await a.debounce('k', 2000, 2);
    const b1 = await b.debounce('k', 2000, 3);
    expect(a2.workflowID).toBe(a1.workflowID);
    expect(b1.workflowID).not.toBe(a1.workflowID);
    expect([await a1.getResult(), await b1.getResult()]).toEqual(['tally-a:2', 'tally-b:3']);

    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      const debouncer = new DebouncerClient(client, {
        workflowName: 'add',
        workflowClassName: 'Tally',
        workflowConfigName: 'tally-b',
      });
      const c1 = await debouncer.debounce('kc', 2000, 4);
      const c2 = await debouncer.debounce('kc', 2000, 5);
      expect(c2.workflowID).toBe(c1.workflowID);
      expect(await c1.getResult()).toBe('tally-b:5');
    } finally {
      await client.destroy();
    }
  }, 60000);

  test('debounces durable object methods', async () => {
    const on = (objectID: string) =>
      new Debouncer({
        workflow: typed,
        target: Typist.ref(objectID),
        startWorkflowParams: { queueName: mailbox, enqueueOptions: { queuePartitionKey: objectID } },
      });
    // Occupy a's mailbox, so its debounced call waits its turn once promoted.
    const busy = await DBOS.startWorkflow(Typist.ref('a'), {
      queueName: mailbox,
      enqueueOptions: { queuePartitionKey: 'a' },
    }).busy();
    await busyStarted.wait();

    const a1 = await on('a').debounce('k', 2000, '1');
    const a2 = await on('a').debounce('k', 2000, '2');
    const b1 = await on('b').debounce('k', 2000, '3');
    expect(a2.workflowID).toBe(a1.workflowID);
    expect(b1.workflowID).not.toBe(a1.workflowID);
    expect(await b1.getResult()).toBe('b:3');
    expect(await a1.getStatus()).toMatchObject({ objectName: 'Typist', objectID: 'a', workflowClassName: '' });
    await retryUntilSuccess(async () => {
      expect((await a1.getStatus())?.status).toBe('ENQUEUED');
    });
    busyRelease.set();
    await busy.getResult();
    expect(await a1.getResult()).toBe('a:2');

    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      const debouncer = new DebouncerClient(client, {
        workflowName: 'typed',
        objectName: 'Typist',
        objectID: 'c',
        startWorkflowParams: { queueName: mailbox, enqueueOptions: { queuePartitionKey: 'c' } },
      });
      const c1 = await debouncer.debounce('kc', 2000, '4');
      const c2 = await debouncer.debounce('kc', 2000, '5');
      expect(c2.workflowID).toBe(c1.workflowID);
      expect(await c1.getResult()).toBe('c:5');
    } finally {
      await client.destroy();
    }
  }, 60000);

  test('a debounce in a workflow replays its recorded debounce', async () => {
    const wfid = randomUUID();
    const debouncedID = await DBOS.withNextWorkflowID(wfid, () => debouncedSender('1'));
    expect(await (await redispatchWorkflowById(wfid)).getResult()).toBe(debouncedID);
    expect(await DBOS.retrieveWorkflow(debouncedID).getResult()).toBe('r:1');
  }, 60000);

  test('a debounce never moves a run to another partition', async () => {
    const on = new Debouncer({
      workflow: partitioned,
      startWorkflowParams: { queueName: mailbox, enqueueOptions: { queuePartitionKey: 'x' } },
    });
    const holder = await on.debounce('k', 600_000, 1);
    // A holder with a matching ID in another partition is a conflict, never rewritten.
    const pg = new Client(getClientConfig(config.systemDatabaseUrl!));
    await pg.connect();
    try {
      await pg.query(`UPDATE dbos.workflow_status SET queue_partition_key = 'y' WHERE workflow_uuid = $1`, [
        holder.workflowID,
      ]);
    } finally {
      await pg.end();
    }
    await expect(on.debounce('k', 600_000, 2)).rejects.toThrow(/duplicated|already exists/i);
    expect(await holder.getStatus()).toMatchObject({ status: 'DELAYED', queuePartitionKey: 'y' });
    await DBOS.cancelWorkflow(holder.workflowID);
  }, 60000);
});
