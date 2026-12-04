import { randomUUID } from 'crypto';
import { DBOS, DBOSClient, Debouncer } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import { DBOSError, DBOSNonExistentWorkflowError, DBOSNonExistentWorkflowsError } from '../src/error';
import {
  generateDBOSTestConfig,
  setUpDBOSTestSysDb,
  Event,
  testUnlessSharded,
  setWfAndChildrenToPending,
  recoverWorkflow,
} from './helpers';

// Custom workflow attributes: a JSON-serializable Record attached to a workflow at creation
// via `StartWorkflowParams.workflowAttributes`, stored as GIN-indexed JSONB and searchable
// via the `attributes` containment filter.
describe('workflow-attributes', () => {
  let config: DBOSConfig;
  let systemDatabaseUrl: string;

  beforeAll(() => {
    config = generateDBOSTestConfig();
    systemDatabaseUrl = config.systemDatabaseUrl!;
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await setUpDBOSTestSysDb(config);
    await DBOS.launch();
    await DBOS.registerQueue(attrQueue.name, { onConflict: 'always_update' });
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  const attrQueue = { name: 'attr_test_queue' };

  // Lets a blocking workflow signal that it has started and wait for release, reset per test.
  const sync: { start?: Event; block?: Event } = {};

  const noopWorkflow = DBOS.registerWorkflow(
    async () => {
      return Promise.resolve();
    },
    { name: 'attrNoop' },
  );

  const childWorkflow = DBOS.registerWorkflow(
    async () => {
      return Promise.resolve(DBOS.workflowID!);
    },
    { name: 'attrChild' },
  );

  const parentWorkflow = DBOS.registerWorkflow(
    async () => {
      return await childWorkflow();
    },
    { name: 'attrParent' },
  );

  const echoWorkflow = DBOS.registerWorkflow(
    async (x: number) => {
      return Promise.resolve(x);
    },
    { name: 'attrEcho' },
  );

  const blockingWorkflow = DBOS.registerWorkflow(
    async () => {
      sync.start?.set();
      await sync.block?.wait();
    },
    { name: 'attrBlocking' },
  );

  const matchedIds = async (input: Parameters<typeof DBOS.listWorkflows>[0]): Promise<Set<string>> => {
    return new Set((await DBOS.listWorkflows(input)).map((s) => s.workflowID));
  };

  test('records attributes on startWorkflow without leaking to children', async () => {
    const wfid = randomUUID();
    const attributes = { customer: 'acme', tier: 3 };
    const handle = await DBOS.startWorkflow(parentWorkflow, { workflowID: wfid, workflowAttributes: attributes })();
    const childId = await handle.getResult();

    const status = (await DBOS.listWorkflows({ workflowIDs: [wfid] }))[0];
    expect(status.attributes).toEqual(attributes);

    // Child workflows do not inherit their parent's attributes
    const childStatus = (await DBOS.listWorkflows({ workflowIDs: [childId] }))[0];
    expect(childStatus.attributes).toBeUndefined();

    // Workflows started without attributes have none
    const handleNoAttrs = await DBOS.startWorkflow(parentWorkflow)();
    await handleNoAttrs.getResult();
    expect((await handleNoAttrs.getStatus())?.attributes).toBeUndefined();
  });

  test('rejects invalid attributes', async () => {
    // Non-object shapes are rejected (casts simulate untyped JS callers).
    await expect(
      DBOS.startWorkflow(noopWorkflow, { workflowAttributes: 'nope' as unknown as Record<string, unknown> })(),
    ).rejects.toThrow(/must be a key-value object/);
    await expect(
      DBOS.startWorkflow(noopWorkflow, { workflowAttributes: [1, 2] as unknown as Record<string, unknown> })(),
    ).rejects.toThrow(/must be a key-value object/);

    // Objects that cannot be serialized to JSON are rejected.
    await expect(
      DBOS.startWorkflow(noopWorkflow, { workflowAttributes: { count: 1n } as unknown as Record<string, unknown> })(),
    ).rejects.toThrow(/must be JSON-serializable/);
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    await expect(DBOS.startWorkflow(noopWorkflow, { workflowAttributes: circular })()).rejects.toThrow(
      /must be JSON-serializable/,
    );

    // Objects whose only keys are non-serializable serialize to "{}" and are rejected.
    await expect(
      DBOS.startWorkflow(noopWorkflow, {
        workflowAttributes: { fn: () => {} } as unknown as Record<string, unknown>,
      })(),
    ).rejects.toThrow(/no JSON-serializable properties/);

    // The client enqueue path validates too.
    const client = await DBOSClient.create({ systemDatabaseUrl });
    try {
      await expect(
        client.enqueue({
          queueName: 'unconsumed_queue',
          workflowName: 'clientWorkflow',
          attributes: 5 as unknown as Record<string, unknown>,
        }),
      ).rejects.toThrow(/must be a key-value object/);
    } finally {
      await client.destroy();
    }
  });

  test('records attributes on enqueue', async () => {
    const handle = await DBOS.startWorkflow(echoWorkflow, {
      queueName: attrQueue.name,
      workflowAttributes: { source: 'queue' },
    })(5);
    expect(await handle.getResult()).toBe(5);
    expect((await handle.getStatus())?.attributes).toEqual({ source: 'queue' });
  });

  test('forked workflows inherit attributes', async () => {
    const wfid = randomUUID();
    const attributes = { customer: 'acme' };
    const handle = await DBOS.startWorkflow(noopWorkflow, { workflowID: wfid, workflowAttributes: attributes })();
    await handle.getResult();

    const forkedHandle = await DBOS.forkWorkflow<void>(wfid, 1);
    await forkedHandle.getResult();
    expect((await forkedHandle.getStatus())?.attributes).toEqual(attributes);
  });

  test('client enqueue records attributes', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl });
    try {
      // Enqueue to a queue nothing consumes; the workflow stays ENQUEUED, which is
      // enough to check the attributes recorded at creation.
      const handle = await client.enqueue<typeof echoWorkflow>(
        {
          queueName: 'unconsumed_queue',
          workflowName: 'clientWorkflow',
          attributes: { source: 'client' },
        },
        1,
      );
      expect((await handle.getStatus())?.attributes).toEqual({ source: 'client' });
    } finally {
      await client.destroy();
    }
  });

  test('filters listWorkflows by attribute containment', async () => {
    const h1 = await DBOS.startWorkflow(noopWorkflow, {
      workflowAttributes: { customer: 'acme', tier: 1, beta: true, note: null },
    })();
    const h2 = await DBOS.startWorkflow(noopWorkflow, {
      workflowAttributes: { customer: 'bigco', tier: 2, meta: { region: 'us-east-1' } },
    })();
    await h1.getResult();
    await h2.getResult();

    // Single key
    expect(await matchedIds({ attributes: { customer: 'acme' } })).toEqual(new Set([h1.workflowID]));
    // Multiple keys AND together
    expect(await matchedIds({ attributes: { customer: 'bigco', tier: 2 } })).toEqual(new Set([h2.workflowID]));
    // Value mismatch on one key matches nothing
    expect(await matchedIds({ attributes: { customer: 'acme', tier: 2 } })).toEqual(new Set());
    // Non-string value types
    expect(await matchedIds({ attributes: { tier: 1 } })).toEqual(new Set([h1.workflowID]));
    expect(await matchedIds({ attributes: { beta: true } })).toEqual(new Set([h1.workflowID]));
    expect(await matchedIds({ attributes: { note: null } })).toEqual(new Set([h1.workflowID]));
    expect(await matchedIds({ attributes: { meta: { region: 'us-east-1' } } })).toEqual(new Set([h2.workflowID]));
    // Composes with other filters
    expect(await matchedIds({ attributes: { tier: 1 }, workflowIDs: [h2.workflowID] })).toEqual(new Set());
    // Workflows without a matching key never match
    expect(await matchedIds({ attributes: { missing: 'key' } })).toEqual(new Set());
  });

  test('filters listQueuedWorkflows by attributes', async () => {
    sync.start = new Event();
    sync.block = new Event();

    const handle = await DBOS.startWorkflow(blockingWorkflow, {
      queueName: attrQueue.name,
      workflowAttributes: { side: 'queued' },
    })();
    await sync.start.wait();

    const statuses = await DBOS.listQueuedWorkflows({ attributes: { side: 'queued' } });
    expect(statuses.map((s) => s.workflowID)).toEqual([handle.workflowID]);
    expect(await DBOS.listQueuedWorkflows({ attributes: { side: 'other' } })).toEqual([]);

    sync.block.set();
    await handle.getResult();
  });

  const attributesOf = async (workflowID: string) => (await DBOS.getWorkflowStatus(workflowID))?.attributes;

  const markerStep = DBOS.registerStep(async (label: string) => Promise.resolve(label), { name: 'attrMarker' });

  // Updates a target workflow's attributes between two real steps.
  const managementWorkflow = DBOS.registerWorkflow(
    async (targetID: string) => {
      await markerStep('before');
      await DBOS.updateWorkflowAttributes(targetID, { phase: 'managed' });
      await DBOS.updateWorkflowAttributes(targetID, { owner: 'mgmt' }, { merge: true });
      await markerStep('after');
    },
    { name: 'attrManagement' },
  );

  const selfUpdatingWorkflow = DBOS.registerWorkflow(
    async () => {
      await DBOS.updateWorkflowAttributes(DBOS.workflowID!, { phase: 'running' });
      await DBOS.updateWorkflowAttributes(DBOS.workflowID!, { progress: 50 }, { merge: true });
    },
    { name: 'attrSelfUpdating' },
  );

  // Returns the error code and message updating `targetID` threw; a replayed error keeps those, not its class.
  const updateMissingWorkflow = DBOS.registerWorkflow(
    async (targetID: string) => {
      try {
        await DBOS.updateWorkflowAttributes(targetID, { phase: 'managed' });
        return 'updated';
      } catch (e) {
        return `${(e as DBOSError).dbosErrorCode}: ${(e as Error).message}`;
      }
    },
    { name: 'attrUpdateMissing' },
  );

  test('updates attributes after creation', async () => {
    const wfid = randomUUID();
    await (
      await DBOS.startWorkflow(noopWorkflow, { workflowID: wfid, workflowAttributes: { customer: 'acme', tier: 1 } })()
    ).getResult();
    expect(await attributesOf(wfid)).toEqual({ customer: 'acme', tier: 1 });

    // Replace overwrites the whole map, and moves updated_at.
    const updatedBefore = (await DBOS.getWorkflowStatus(wfid))!.updatedAt!;
    await new Promise((resolve) => setTimeout(resolve, 10));
    await DBOS.updateWorkflowAttributes(wfid, { tier: 2 });
    expect(await attributesOf(wfid)).toEqual({ tier: 2 });
    expect((await DBOS.getWorkflowStatus(wfid))!.updatedAt!).toBeGreaterThan(updatedBefore);

    // Merge keeps the other keys, overwrites matching ones, is shallow, stores null as null, and moves updated_at.
    await DBOS.updateWorkflowAttributes(wfid, { customer: 'acme' });
    const updatedBeforeMerge = (await DBOS.getWorkflowStatus(wfid))!.updatedAt!;
    await new Promise((resolve) => setTimeout(resolve, 10));
    await DBOS.updateWorkflowAttributes(wfid, { tier: 3, nested: { old: 1 }, nullable: null }, { merge: true });
    expect((await DBOS.getWorkflowStatus(wfid))!.updatedAt!).toBeGreaterThan(updatedBeforeMerge);
    await DBOS.updateWorkflowAttributes(wfid, { nested: { new: 2 }, 'a.b': 1 }, { merge: true });
    let expected: Record<string, unknown> = { customer: 'acme', tier: 3, nested: { new: 2 }, nullable: null, 'a.b': 1 };
    expect(await attributesOf(wfid)).toEqual(expected);

    // Keys that need escaping in JSON paths, and values of every JSON type
    const special = {
      'a[0]': 1,
      $: 2,
      'a b': 3,
      "a'b": 4,
      'a\\b': 5,
      é: 6,
      日本: 7,
      '': 8,
      list: [1, 'two', null],
      float: 1.5,
      bool: false,
      text: 'it\'s "quoted"',
    };
    await DBOS.updateWorkflowAttributes(wfid, special, { merge: true });
    await DBOS.updateWorkflowAttributes(wfid, { é: 'again', 'a[0]': null }, { merge: true });
    expected = { ...expected, ...special, é: 'again', 'a[0]': null };
    expect(await attributesOf(wfid)).toEqual(expected);

    // Merging an empty map changes nothing.
    await DBOS.updateWorkflowAttributes(wfid, {}, { merge: true });
    expect(await attributesOf(wfid)).toEqual(expected);

    // A workflow created without attributes can get them, and a merge into none gives just the new keys.
    const noAttrs = randomUUID();
    await (await DBOS.startWorkflow(noopWorkflow, { workflowID: noAttrs })()).getResult();
    expect(await attributesOf(noAttrs)).toBeUndefined();
    await DBOS.updateWorkflowAttributes(noAttrs, { added: 'later' });
    expect(await attributesOf(noAttrs)).toEqual({ added: 'later' });
    await DBOS.updateWorkflowAttributes(noAttrs, null);
    await DBOS.updateWorkflowAttributes(noAttrs, { merged: true }, { merge: true });
    expect(await attributesOf(noAttrs)).toEqual({ merged: true });

    // null clears the attributes.
    await DBOS.updateWorkflowAttributes(wfid, null);
    expect(await attributesOf(wfid)).toBeUndefined();
  });

  test('rejects invalid attribute updates', async () => {
    const wfid = randomUUID();
    await (await DBOS.startWorkflow(noopWorkflow, { workflowID: wfid, workflowAttributes: { keep: 1 } })()).getResult();

    await expect(
      DBOS.updateWorkflowAttributes(wfid, ['not', 'a', 'map'] as unknown as Record<string, unknown>),
    ).rejects.toThrow(/must be a key-value object/);
    await expect(DBOS.updateWorkflowAttributes(wfid, { count: 1n })).rejects.toThrow(/must be JSON-serializable/);
    await expect(DBOS.updateWorkflowAttributes(wfid, { count: 1n }, { merge: true })).rejects.toThrow(
      /must be JSON-serializable/,
    );
    await expect(DBOS.updateWorkflowAttributes(wfid, null, { merge: true })).rejects.toThrow(
      /Cannot merge null into workflow attributes/,
    );
    const missing = undefined as unknown as Record<string, unknown>;
    await expect(DBOS.updateWorkflowAttributes(wfid, missing)).rejects.toThrow(/got undefined/);
    await expect(DBOS.updateWorkflowAttributes(wfid, missing, { merge: true })).rejects.toThrow(/got undefined/);
    expect(await attributesOf(wfid)).toEqual({ keep: 1 });
  });

  test('updating the attributes of a missing workflow throws', async () => {
    const missing = randomUUID();
    await expect(DBOS.updateWorkflowAttributes(missing, { a: 1 })).rejects.toBeInstanceOf(DBOSNonExistentWorkflowError);
    await expect(DBOS.updateWorkflowAttributes(missing, null)).rejects.toBeInstanceOf(DBOSNonExistentWorkflowError);
    await expect(DBOS.updateWorkflowAttributes(missing, { a: 1 }, { merge: true })).rejects.toBeInstanceOf(
      DBOSNonExistentWorkflowError,
    );
    const client = await DBOSClient.create({ systemDatabaseUrl });
    try {
      await expect(client.updateWorkflowAttributes(missing, { a: 1 })).rejects.toBeInstanceOf(
        DBOSNonExistentWorkflowError,
      );
      await expect(client.updateWorkflowAttributes(missing, null)).rejects.toBeInstanceOf(DBOSNonExistentWorkflowError);
      await expect(client.updateWorkflowAttributes(missing, { a: 1 }, { merge: true })).rejects.toBeInstanceOf(
        DBOSNonExistentWorkflowError,
      );
    } finally {
      await client.destroy();
    }
    expect(await DBOS.getWorkflowStatus(missing)).toBeNull();

    // A workflow that exists matches its row, with no attributes or with unchanged ones.
    const handle = await DBOS.startWorkflow(noopWorkflow)();
    await handle.getResult();
    await DBOS.updateWorkflowAttributes(handle.workflowID, null);
    await DBOS.updateWorkflowAttributes(handle.workflowID, null);
    await DBOS.updateWorkflowAttributes(handle.workflowID, {}, { merge: true });
    await DBOS.updateWorkflowAttributes(handle.workflowID, { a: 1 }, { merge: true });
    await DBOS.updateWorkflowAttributes(handle.workflowID, { a: 1 });
    expect(await attributesOf(handle.workflowID)).toEqual({ a: 1 });
  });

  test('inside a workflow, the missing-workflow error is the step outcome a replay throws', async () => {
    const targetID = randomUUID();
    const wfid = randomUUID();
    const thrown = `${new DBOSNonExistentWorkflowError('').dbosErrorCode}: Workflow ${targetID} does not exist`;
    await expect(
      (await DBOS.startWorkflow(updateMissingWorkflow, { workflowID: wfid })(targetID)).getResult(),
    ).resolves.toBe(thrown);
    const steps = (await DBOS.listWorkflowSteps(wfid))!;
    expect(steps.map((s) => s.name)).toEqual(['DBOS.updateWorkflowAttributes']);
    expect(steps[0].error?.message).toBe(`Workflow ${targetID} does not exist`);

    // The target now exists, but the replay throws the recorded error rather than updating it.
    await (await DBOS.startWorkflow(noopWorkflow, { workflowID: targetID })()).getResult();
    await setWfAndChildrenToPending(wfid);
    await expect((await recoverWorkflow(wfid)).getResult()).resolves.toBe(thrown);
    expect(await attributesOf(targetID)).toBeUndefined();
    expect((await DBOS.listWorkflowSteps(wfid))!.map((s) => s.name)).toEqual(['DBOS.updateWorkflowAttributes']);
  });

  test('merges many keys', async () => {
    const handle = await DBOS.startWorkflow(noopWorkflow, { workflowAttributes: { k0: 'old', keep: true } })();
    await handle.getResult();
    const many = Object.fromEntries(Array.from({ length: 300 }, (_, i) => [`k${i}`, i]));
    await DBOS.updateWorkflowAttributes(handle.workflowID, many, { merge: true });
    expect(await attributesOf(handle.workflowID)).toEqual({ ...many, keep: true });
  });

  test('concurrent merges keep every key', async () => {
    const handle = await DBOS.startWorkflow(noopWorkflow)();
    await handle.getResult();
    const n = 8;
    await Promise.all(
      Array.from({ length: n }, (_, i) =>
        DBOS.updateWorkflowAttributes(handle.workflowID, { [String(i)]: i, last: i }, { merge: true }),
      ),
    );
    const attributes = { ...(await attributesOf(handle.workflowID)) };
    expect(attributes.last).toBeGreaterThanOrEqual(0);
    expect(attributes.last).toBeLessThan(n);
    delete attributes.last;
    expect(attributes).toEqual(Object.fromEntries(Array.from({ length: n }, (_, i) => [String(i), i])));
  });

  test('merges after a rewind', async () => {
    const handle = await DBOS.startWorkflow(noopWorkflow, { workflowAttributes: { source: 'original' } })();
    await handle.getResult();
    for (const attempt of [1, 2]) {
      await (await DBOS.rewindWorkflow(handle.workflowID)).getResult();
      await DBOS.updateWorkflowAttributes(handle.workflowID, { [`rewind_${attempt}`]: true }, { merge: true });
    }
    expect(await attributesOf(handle.workflowID)).toEqual({ source: 'original', rewind_1: true, rewind_2: true });
  });

  test('a workflow updates its own attributes, each update a step', async () => {
    const wfid = randomUUID();
    await (
      await DBOS.startWorkflow(selfUpdatingWorkflow, { workflowID: wfid, workflowAttributes: { phase: 'start' } })()
    ).getResult();
    expect(await attributesOf(wfid)).toEqual({ phase: 'running', progress: 50 });
    const steps = await DBOS.listWorkflowSteps(wfid);
    expect(steps!.map((s) => s.name)).toEqual(['DBOS.updateWorkflowAttributes', 'DBOS.updateWorkflowAttributes']);
  });

  test('inside a workflow, a replay does not re-apply the update', async () => {
    const targetID = randomUUID();
    await (
      await DBOS.startWorkflow(echoWorkflow, { workflowID: targetID, workflowAttributes: { phase: 'start' } })(5)
    ).getResult();

    const mgmtID = randomUUID();
    await (await DBOS.startWorkflow(managementWorkflow, { workflowID: mgmtID })(targetID)).getResult();
    expect(await attributesOf(targetID)).toEqual({ phase: 'managed', owner: 'mgmt' });
    const names = (await DBOS.listWorkflowSteps(mgmtID))!.map((s) => s.name);
    expect(names).toEqual([
      'attrMarker',
      'DBOS.updateWorkflowAttributes',
      'DBOS.updateWorkflowAttributes',
      'attrMarker',
    ]);

    // Replay the workflow: its recorded updates return without running again.
    await DBOS.updateWorkflowAttributes(targetID, { phase: 'external' });
    await setWfAndChildrenToPending(mgmtID);
    await (await recoverWorkflow(mgmtID)).getResult();
    expect(await attributesOf(targetID)).toEqual({ phase: 'external' });
    expect((await DBOS.listWorkflowSteps(mgmtID))!.map((s) => s.name)).toEqual(names);
  });

  // An unsharded system database refuses a shard key, which shows the key reaches it.
  testUnlessSharded('passes the shard key to the system database', async () => {
    const handle = await DBOS.startWorkflow(noopWorkflow)();
    await handle.getResult();
    await expect(DBOS.updateWorkflowAttributes(handle.workflowID, { a: 1 }, { shardKey: 'some-key' })).rejects.toThrow(
      /not sharded/,
    );
    const client = await DBOSClient.create({ systemDatabaseUrl });
    try {
      await expect(
        client.updateWorkflowAttributes(handle.workflowID, { a: 1 }, { shardKey: 'some-key' }),
      ).rejects.toThrow(/not sharded/);
    } finally {
      await client.destroy();
    }
    expect(await attributesOf(handle.workflowID)).toBeUndefined();
  });

  test('client updates attributes', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl });
    try {
      const handle = await client.enqueue(
        { queueName: 'unconsumed_queue', workflowName: 'clientWorkflow', attributes: { source: 'client' } },
        1,
      );
      expect((await handle.getStatus())?.attributes).toEqual({ source: 'client' });

      await client.updateWorkflowAttributes(handle.workflowID, { source: 'updated' });
      expect((await handle.getStatus())?.attributes).toEqual({ source: 'updated' });

      await client.updateWorkflowAttributes(handle.workflowID, { count: 1 }, { merge: true });
      expect((await handle.getStatus())?.attributes).toEqual({ source: 'updated', count: 1 });

      await expect(client.updateWorkflowAttributes(handle.workflowID, null, { merge: true })).rejects.toThrow(
        /Cannot merge null into workflow attributes/,
      );
      await expect(
        client.updateWorkflowAttributes(handle.workflowID, 5 as unknown as Record<string, unknown>),
      ).rejects.toThrow(/must be a key-value object/);
      await expect(
        client.updateWorkflowAttributes(handle.workflowID, undefined as unknown as Record<string, unknown>),
      ).rejects.toThrow(/got undefined/);
      expect((await handle.getStatus())?.attributes).toEqual({ source: 'updated', count: 1 });

      await client.updateWorkflowAttributes(handle.workflowID, null);
      expect((await handle.getStatus())?.attributes).toBeUndefined();
    } finally {
      await client.destroy();
    }
  });

  // The internal batch Attribute Update, which Enterprise's attribute handler calls.
  const updateAttributes = (workflowIDs: string[], set: Record<string, unknown>, remove: string[]) =>
    DBOSExecutor.globalInstance!.systemDatabase.updateWorkflowAttributes(workflowIDs, set, true, remove);

  const completedWorkflow = async (attributes?: Record<string, unknown>): Promise<string> => {
    const handle = await DBOS.startWorkflow(noopWorkflow, { workflowAttributes: attributes })();
    await handle.getResult();
    return handle.workflowID;
  };

  test('a batch update sets and removes keys', async () => {
    const first = await completedWorkflow({ customer: 'acme', stale: 1, nested: { old: 1 }, 'dbos.reserved': 'kept' });
    const second = await completedWorkflow({ stale: 2, region: 'eu' });
    const untouched = await completedWorkflow();

    // A duplicate ID counts once, and removing a key a workflow lacks is no error.
    await updateAttributes([first, second, first], { nested: { new: 2 }, nullable: null }, ['stale', 'absent']);
    expect(await attributesOf(first)).toEqual({
      customer: 'acme',
      nested: { new: 2 },
      nullable: null,
      'dbos.reserved': 'kept',
    });
    expect(await attributesOf(second)).toEqual({ region: 'eu', nested: { new: 2 }, nullable: null });
    expect(await attributesOf(untouched)).toBeUndefined();

    await updateAttributes([second], {}, ['region', 'nested', 'nullable']);
    expect(await attributesOf(second)).toEqual({});
  });

  test('a batch update removes keys that need escaping in an array literal', async () => {
    const keys = ['a"b', 'a\\b', '', 'a,b', '{a}', 'a b', 'NULL', "a'b", 'é', '😀', 'a\nb'];
    const wfid = await completedWorkflow({ keep: true, ...Object.fromEntries(keys.map((key) => [key, 1])) });
    await updateAttributes([wfid], {}, keys);
    expect(await attributesOf(wfid)).toEqual({ keep: true });
  });

  // The API can't store non-object attributes, so these are written directly.
  testUnlessSharded('a batch update treats non-object attributes as empty', async () => {
    const wfid = await completedWorkflow();
    for (const stored of [null, 'null', '[1, 2]', '"text"', '3', 'true']) {
      await DBOSExecutor.globalInstance!.systemDatabase.pool.query(
        `UPDATE dbos.workflow_status SET attributes = $1::jsonb WHERE workflow_uuid = $2`,
        [stored, wfid],
      );
      await updateAttributes([wfid], { a: 1 }, ['b']);
      expect(await attributesOf(wfid)).toEqual({ a: 1 });
    }
  });

  test('the attribute list filter matches what a batch update wrote', async () => {
    const ids = [
      await completedWorkflow({ stale: true }),
      await completedWorkflow({ stale: true }),
      await completedWorkflow({ stale: true }),
    ];
    await updateAttributes(ids.slice(0, 2), { ticket: 'INC-412' }, ['stale']);
    expect(await matchedIds({ workflowIDs: ids, attributes: { ticket: 'INC-412' } })).toEqual(new Set(ids.slice(0, 2)));
    expect(await matchedIds({ workflowIDs: ids, attributes: { stale: true } })).toEqual(new Set([ids[2]]));
  });

  test('concurrent batch updates keep every change', async () => {
    const old = Object.fromEntries(Array.from({ length: 8 }, (_, i) => [`old${i}`, i]));
    const ids = [await completedWorkflow(old), await completedWorkflow(old)];

    await Promise.all(Array.from({ length: 8 }, (_, i) => updateAttributes(ids, { [`new${i}`]: i }, [`old${i}`])));

    const expected = Object.fromEntries(Array.from({ length: 8 }, (_, i) => [`new${i}`, i]));
    for (const wfid of ids) {
      expect(await attributesOf(wfid)).toEqual(expected);
    }
  });

  test('a batch update refuses a key both set and removed, and removal without merge', async () => {
    const wfid = await completedWorkflow({ customer: 'acme' });

    await expect(updateAttributes([wfid], { customer: 'bigco', tier: 1 }, ['customer'])).rejects.toThrow(
      /both set and removed: customer/,
    );
    await expect(
      DBOSExecutor.globalInstance!.systemDatabase.updateWorkflowAttributes([wfid], {}, false, ['customer']),
    ).rejects.toThrow(/requires merge/);
    expect(await attributesOf(wfid)).toEqual({ customer: 'acme' });

    // Only the set map's own keys conflict, not inherited ones.
    await updateAttributes([wfid], { tier: 1 }, ['constructor', 'toString']);
    expect(await attributesOf(wfid)).toEqual({ customer: 'acme', tier: 1 });
  });

  test('a batch update refuses missing workflows and writes nothing', async () => {
    const existing = await completedWorkflow({ customer: 'acme' });
    // An ID may hold the separator the message joins IDs with.
    const missing = [`missing, ${randomUUID()}`, randomUUID()];

    const refused: unknown = await updateAttributes([missing[0], existing, missing[1], missing[0]], { tier: 1 }, [
      'customer',
    ]).catch((e: unknown) => e);
    expect(refused).toBeInstanceOf(DBOSNonExistentWorkflowsError);
    expect((refused as DBOSNonExistentWorkflowsError).missingWorkflowIDs).toEqual(missing);
    expect(await attributesOf(existing)).toEqual({ customer: 'acme' });
  });

  // Debouncing is not supported on a sharded system database.
  testUnlessSharded('debounced user workflow gets attributes', async () => {
    const debouncer = new Debouncer({
      workflow: echoWorkflow,
      startWorkflowParams: { workflowAttributes: { source: 'debouncer' } },
    });
    const handle = await debouncer.debounce('key', 1000, 5);
    expect(await handle.getResult()).toBe(5);
    expect((await handle.getStatus())?.attributes).toEqual({ source: 'debouncer' });
  });
});
