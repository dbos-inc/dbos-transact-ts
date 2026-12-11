import { randomUUID } from 'node:crypto';
import { Client } from 'pg';
import { ConfiguredInstance, DBOS, DBOSClient, DBOSConfig, Debouncer, DurableObject, StatusString } from '../src';
import { DBOSJSON, serializeFunctionInputOutput } from '../src/serialization';
import { EventEmitter } from 'node:events';
import { DBOSExecutor } from '../src/dbos-executor';
import { getClientConfig } from '../src/utils';
import { getFunctionRegistration } from '../src/decorators';
import { DBOSConflictingWorkflowError } from '../src/error';
import { enqueueWorkflows, prepareEnqueuedWorkflow } from '../src/eventreceiver';
import {
  describeUnlessSharded,
  Event,
  generateDBOSTestConfig,
  redispatchWorkflowById,
  retryUntilSuccess,
  setUpDBOSTestSysDb,
} from './helpers';

// Registered by call, with listed workflow and step methods.
class Agent extends DurableObject {
  readonly client = { builtFor: this.objectID };

  async onMessage(text: string): Promise<string> {
    return `${this.objectID}:${await this.echo(text)}`;
  }

  async echo(text: string): Promise<string> {
    return Promise.resolve(`${text}/${this.client.builtFor}`);
  }
}
DBOS.registerDurableObject(Agent, { name: 'Agent', workflows: { onMessage: {} }, steps: { echo: {} } });

const blockStarted: Record<string, Event> = {};
const blockRelease = new Event();

// Registered by decorators.
@DBOS.durableObject('Greeter')
class Greeter extends DurableObject {
  @DBOS.workflow()
  async greet(name: string): Promise<string> {
    return Promise.resolve(`${this.objectID} greets ${name}`);
  }

  @DBOS.workflow()
  async block(tag: string): Promise<string> {
    blockStarted[tag].set();
    await blockRelease.wait();
    return tag;
  }
}

// Decorated workflow, plus a step listed by the registration call.
class Mixed extends DurableObject {
  @DBOS.workflow()
  async run(): Promise<string> {
    return await this.extra();
  }

  async extra(): Promise<string> {
    return Promise.resolve(this.objectID);
  }
}
DBOS.registerDurableObject(Mixed, { name: 'Mixed', steps: { extra: {} } });

@DBOS.durableObject('AgentBase')
class AgentBase extends DurableObject {
  @DBOS.workflow()
  async hello(): Promise<string> {
    return Promise.resolve(`${this.objectName}:${this.objectID}`);
  }
}

@DBOS.durableObject('SupportAgent')
class SupportAgent extends AgentBase {}

// An unregistered override is a plain method, so recovery still finds the inherited workflow.
@DBOS.durableObject('PlainOverride')
class PlainOverride extends AgentBase {
  override async hello(): Promise<string> {
    return super.hello();
  }
}

const flaky = { failing: false };

@DBOS.durableObject('Flaky')
class Flaky extends DurableObject {
  constructor() {
    super();
    if (flaky.failing) throw new Error('dependency unavailable');
  }

  @DBOS.workflow()
  async handle(x: number): Promise<number> {
    return Promise.resolve(x);
  }
}

class Counter extends ConfiguredInstance {
  @DBOS.workflow()
  async add(x: number): Promise<string> {
    return Promise.resolve(`${this.name}:${x}`);
  }
}
const counter = new Counter('counter-a');
// Unbound, as batch enqueue takes the target separately.
// eslint-disable-next-line @typescript-eslint/unbound-method
const agentOnMessage = Agent.prototype.onMessage;
// eslint-disable-next-line @typescript-eslint/unbound-method
const counterAdd = Counter.prototype.add;

describe('durable object registration', () => {
  test('refs are built only by ref() and carry their identity', () => {
    expect(() => new Agent()).toThrow(/cannot be constructed directly; use Agent.ref/);
    class Unregistered extends DurableObject {}
    expect(() => Unregistered.ref('x')).toThrow(/must be registered/);
    expect(() => Agent.ref('')).toThrow(/non-empty string/);

    const a = Agent.ref('a');
    expect([a.objectName, a.objectID, a.client.builtFor]).toEqual(['Agent', 'a', 'a']);
    expect(a.equals(Agent.ref('a'))).toBe(true);
    expect(a.equals(Agent.ref('b'))).toBe(false);
    expect(Greeter.ref('a').equals(a)).toBe(false);
  });

  test('registration rules', () => {
    class Again extends DurableObject {}
    expect(() => DBOS.registerDurableObject(Again, { name: 'Agent' })).toThrow(/Duplicate registration/);
    expect(() => DBOS.registerDurableObject(Agent, { name: 'Agent2' })).toThrow(/already registered as a durable/);
    expect(() => DBOS.registerDurableObject(class NotAnObject {} as never, { name: 'NotAnObject' })).toThrow(
      /extending DurableObject/,
    );
    expect(() => DBOS.registerDurableObject(Again, { name: '' })).toThrow(/non-empty string/);
    expect(() => DBOS.registerDurableObject(Again, { name: 'BadFlag', serialization: 'xml' as never })).toThrow(
      /invalid serialization "xml"/,
    );

    class Listing extends DurableObject {
      async a(): Promise<void> {}
    }
    expect(() => DBOS.registerDurableObject(Listing, { name: 'Listing', workflows: { nope: {} } as never })).toThrow(
      /has no method nope/,
    );
    expect(() =>
      DBOS.registerDurableObject(Listing, { name: 'Listing', workflows: { a: {} }, steps: { a: {} } }),
    ).toThrow(/both a workflow and a step/);
    // A refused registration changes nothing.
    // eslint-disable-next-line @typescript-eslint/unbound-method
    expect(getFunctionRegistration(Listing.prototype.a)).toBeUndefined();
    expect(() => DBOS.registerDurableObject(Greeter, { name: 'Greeter2' })).toThrow(/already registered/);

    class Decorated extends DurableObject {
      @DBOS.workflow()
      async run(): Promise<void> {}
    }
    expect(() => DBOS.registerDurableObject(Decorated, { name: 'Decorated', workflows: { run: {} } })).toThrow(
      /already registered, for example by a decorator/,
    );
  });

  test('object names share the class-name namespace, and @DBOS.className cannot combine', () => {
    @DBOS.className('TakenName')
    class TakenClass {
      @DBOS.workflow()
      static async w(): Promise<void> {}
    }
    void TakenClass;
    class Taker extends DurableObject {}
    expect(() => DBOS.registerDurableObject(Taker, { name: 'TakenName' })).toThrow(/share one namespace/);

    expect(() => {
      @DBOS.durableObject('NamedTwice')
      @DBOS.className('OtherName')
      class NamedTwice extends DurableObject {}
      void NamedTwice;
    }).toThrow(/cannot also be named with @DBOS.className/);
    expect(() => {
      @DBOS.className('OtherName2')
      @DBOS.durableObject('NamedTwice2')
      class NamedTwice2 extends DurableObject {}
      void NamedTwice2;
    }).toThrow(/cannot also be named with @DBOS.className/);
  });

  test('code before super() can neither break nor take the identity ref() is handing over', () => {
    @DBOS.durableObject('HandoffPeer')
    class HandoffPeer extends DurableObject {}

    // A ref made before super() leaves the outer object's identity intact.
    class HandoffOwner extends DurableObject {
      readonly peer: HandoffPeer;
      constructor() {
        const peer = HandoffPeer.ref('p');
        super();
        this.peer = peer;
      }
    }
    DBOS.registerDurableObject(HandoffOwner, { name: 'HandoffOwner' });
    const owner = HandoffOwner.ref('o');
    expect([owner.objectName, owner.objectID]).toEqual(['HandoffOwner', 'o']);
    expect([owner.peer.objectName, owner.peer.objectID]).toEqual(['HandoffPeer', 'p']);

    // Constructing another object type directly before super() is refused, not handed this one's identity.
    class HandoffThief extends DurableObject {
      constructor() {
        new HandoffPeer();
        super();
      }
    }
    DBOS.registerDurableObject(HandoffThief, { name: 'HandoffThief' });
    expect(() => HandoffThief.ref('t')).toThrow(/HandoffPeer is a durable object and cannot be constructed directly/);

    // Nothing is left pending: direct construction is still refused, and refs still work.
    expect(() => new HandoffPeer()).toThrow(/cannot be constructed directly/);
    expect(HandoffOwner.ref('again').objectID).toBe('again');
  });

  test('a round-tripped ref keeps its own live dependencies', async () => {
    const peer = Emitting.ref('e');
    // A listener added after construction, which the rebuilt ref's fresh emitter doesn't have.
    peer.bus.on('data', () => undefined);
    const roundTrip = async <T>(value: T) =>
      (await serializeFunctionInputOutput(value, ['wf', '<arguments>'], DBOSJSON, undefined)).deserialized;
    const rebuilt = [
      await roundTrip(peer),
      (await roundTrip({ nested: { peer } })).nested.peer,
      (await roundTrip(new Map([['k', peer]]))).get('k')!,
    ];
    for (const ref of rebuilt) {
      expect(ref.equals(peer)).toBe(true);
      expect(ref).not.toBe(peer);
      expect(() => ref.bus.emit('data')).not.toThrow();
    }
  });

  test('workflows must be instance methods on registered classes', () => {
    class StaticWorkflow extends DurableObject {
      @DBOS.workflow()
      async run(): Promise<void> {}

      @DBOS.workflow()
      static async shared(): Promise<void> {}
    }
    expect(() => DBOS.registerDurableObject(StaticWorkflow, { name: 'StaticWorkflow' })).toThrow(
      /must be an instance method to be a workflow/,
    );
    // Checks run before tagging, so the refused class's workflow is left untouched.
    // eslint-disable-next-line @typescript-eslint/unbound-method
    expect(getFunctionRegistration(StaticWorkflow.prototype.run)?.isDurableObjectMethod).toBeUndefined();

    class StaticStep extends DurableObject {
      @DBOS.step()
      static async helper(): Promise<number> {
        return Promise.resolve(1);
      }
    }
    DBOS.registerDurableObject(StaticStep, { name: 'StaticStep' });

    class UndecoratedBase extends DurableObject {
      @DBOS.workflow()
      async run(): Promise<void> {}
    }
    class FromUndecorated extends UndecoratedBase {}
    expect(() => DBOS.registerDurableObject(FromUndecorated, { name: 'FromUndecorated' })).toThrow(
      /inherits workflow UndecoratedBase.run from a class that is not a durable object/,
    );
  });
});

// State read and written by workflows and steps.
@DBOS.durableObject('Store')
class Store extends DurableObject {
  @DBOS.workflow()
  async readThenWrite(value: number): Promise<number | undefined> {
    const before = await this.state.get<number>('n');
    await this.state.set('n', value);
    return before;
  }

  @DBOS.step()
  async writeFromStep(value: string): Promise<void> {
    await this.state.set('fromStep', value);
  }

  @DBOS.workflow()
  async stepWrites(value: string): Promise<string | undefined> {
    await this.writeFromStep(value);
    return await this.state.get<string>('fromStep');
  }

  @DBOS.workflow()
  async readKeys(keys: string[]): Promise<string[]> {
    return Object.keys(await this.state.getMany(keys));
  }
}

// An abstract registered base: its concrete subclasses inherit its workflow and fill in the rest.
@DBOS.durableObject('AbstractGreeter')
abstract class AbstractGreeter extends DurableObject {
  @DBOS.workflow()
  async greet(): Promise<string> {
    return `${await this.salutation()}, ${this.objectID}`;
  }

  abstract salutation(): Promise<string>;
}

@DBOS.durableObject('EnglishGreeter')
class EnglishGreeter extends AbstractGreeter {
  async salutation(): Promise<string> {
    return Promise.resolve('Hello');
  }
}

@DBOS.durableObject('FrenchGreeter')
class FrenchGreeter extends AbstractGreeter {
  async salutation(): Promise<string> {
    return Promise.resolve('Bonjour');
  }
}

// Registered without decorators, as an abstract class.
abstract class AbstractListed extends DurableObject {
  async run(): Promise<string> {
    return Promise.resolve(this.objectName);
  }
}
DBOS.registerDurableObject(AbstractListed, { name: 'AbstractListed', workflows: { run: {} } });

class ConcreteListed extends AbstractListed {}
DBOS.registerDurableObject(ConcreteListed, { name: 'ConcreteListed' });

// Registered under a name other than its class's, with a debouncer built before launch renames it.
class RenamedCounter extends DurableObject {
  async add(n: number): Promise<number> {
    return Promise.resolve(n);
  }
}
DBOS.registerDurableObject(RenamedCounter, { name: 'renamed-counter', workflows: { add: {} } });
// eslint-disable-next-line @typescript-eslint/unbound-method
const renamedDebouncer = new Debouncer({ workflow: RenamedCounter.prototype.add, target: RenamedCounter.ref('r1') });

// Workflows and state serialized as their object type sets, unless a method or write names its own.
@DBOS.durableObject('PortableBox', { serialization: 'portable' })
class PortableBox extends DurableObject {
  @DBOS.workflow()
  async put(value: number): Promise<number> {
    await this.state.set('v', value);
    await this.state.set('n', value, { serializationType: 'native' });
    return value;
  }

  @DBOS.workflow({ serialization: 'native' })
  async putNative(value: number): Promise<number> {
    return Promise.resolve(value);
  }

  @DBOS.workflow()
  async isDate(value: unknown): Promise<boolean> {
    return Promise.resolve(value instanceof Date);
  }
}

// A subclass inherits its registered base's format unless it sets its own.
@DBOS.durableObject('PortableChild')
class PortableChild extends PortableBox {}

@DBOS.durableObject('NativeChild', { serialization: 'native' })
class NativeChild extends PortableBox {}

// eslint-disable-next-line @typescript-eslint/unbound-method
const portablePut = PortableBox.prototype.put;

// A ref whose live dependency changes after construction.
class Emitting extends DurableObject {
  readonly bus = new EventEmitter();
}
DBOS.registerDurableObject(Emitting, { name: 'Emitting' });

// Refs passed around as arguments, results, step outputs and state values.
@DBOS.durableObject('Peer')
class Peer extends DurableObject {
  readonly live = { builtFor: this.objectID };

  @DBOS.workflow()
  async relay(other: Peer): Promise<Peer> {
    const echoed = await this.echoRef(other);
    await this.state.set('peer', echoed);
    return (await this.state.get<Peer>('peer'))!;
  }

  @DBOS.step()
  async echoRef(other: Peer): Promise<Peer> {
    return Promise.resolve(other);
  }

  @DBOS.workflow({ serialization: 'portable' })
  async portableTake(other: Peer): Promise<string> {
    return Promise.resolve(other.objectID);
  }
}

describeUnlessSharded('durable object execution', () => {
  let config: DBOSConfig;
  const mailbox = 'do_mailbox';
  const plain = 'do_plain';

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

  test('registration is refused after launch', () => {
    class Late extends DurableObject {}
    expect(() => DBOS.registerDurableObject(Late, { name: 'Late' })).toThrow(/after DBOS.launch/);
  });

  test('a method runs on its object, directly, started and enqueued', async () => {
    const wfid = randomUUID();
    await DBOS.withNextWorkflowID(wfid, async () => {
      expect(await Agent.ref('a').onMessage('hi')).toBe('a:hi/a');
    });
    const status = await DBOS.getWorkflowStatus(wfid);
    expect(status).toMatchObject({ workflowName: 'onMessage', objectName: 'Agent', objectID: 'a' });
    expect(status?.workflowClassName).toBe('');
    expect(status?.workflowConfigName).toBe('');
    expect((await DBOS.listWorkflowSteps(wfid))?.map((s) => s.name)).toEqual(['echo']);

    const started = await DBOS.startWorkflow(Agent.ref('b')).onMessage('yo');
    expect(await started.getResult()).toBe('b:yo/b');

    const queued = await DBOS.startWorkflow(Greeter.ref('g'), { queueName: plain }).greet('ann');
    expect(await queued.getResult()).toBe('g greets ann');

    const mixed = await DBOS.startWorkflow(Mixed.ref('m')).run();
    expect(await mixed.getResult()).toBe('m');
    expect((await DBOS.listWorkflowSteps(mixed.workflowID))?.map((s) => s.name)).toEqual(['extra']);
  });

  test('a workflow method needs a ref as this', async () => {
    await expect(agentOnMessage.call({} as Agent, 'x')).rejects.toThrow(/durable object ref/);
    await expect(agentOnMessage.call(undefined as unknown as Agent, 'x')).rejects.toThrow(
      /must be called on an instance obtained with ref/,
    );
  });

  test('a partitioned mailbox runs one call per object at a time', async () => {
    for (const tag of ['a1', 'a2', 'b1']) blockStarted[tag] = new Event();
    const handles = [];
    for (const [id, tag] of [
      ['a', 'a1'],
      ['a', 'a2'],
      ['b', 'b1'],
    ]) {
      handles.push(
        await DBOS.startWorkflow(Greeter.ref(id), {
          queueName: mailbox,
          enqueueOptions: { queuePartitionKey: id },
        }).block(tag),
      );
    }
    await blockStarted['a1'].wait();
    await blockStarted['b1'].wait();
    expect((await handles[1].getStatus())?.status).toBe(StatusString.ENQUEUED);
    blockRelease.set();
    expect(await Promise.all(handles.map((h) => h.getResult()))).toEqual(['a1', 'a2', 'b1']);
  });

  test('recovery and fork rebuild the object, including inherited workflows', async () => {
    const wfid = randomUUID();
    await DBOS.withNextWorkflowID(wfid, async () => {
      expect(await SupportAgent.ref('c').hello()).toBe('SupportAgent:c');
    });
    expect(await DBOS.getWorkflowStatus(wfid)).toMatchObject({ objectName: 'SupportAgent', objectID: 'c' });
    expect(await (await redispatchWorkflowById(wfid)).getResult()).toBe('SupportAgent:c');

    const forked = await DBOS.forkWorkflow(wfid, 0);
    expect(await forked.getResult()).toBe('SupportAgent:c');
    expect(await forked.getStatus()).toMatchObject({ objectName: 'SupportAgent', objectID: 'c' });

    const plainID = randomUUID();
    await DBOS.withNextWorkflowID(plainID, async () => {
      expect(await PlainOverride.ref('d').hello()).toBe('PlainOverride:d');
    });
    expect(await (await redispatchWorkflowById(plainID)).getResult()).toBe('PlainOverride:d');
  });

  test('subclasses of an abstract registered base inherit its workflows', async () => {
    const wfid = randomUUID();
    await DBOS.withNextWorkflowID(wfid, async () => {
      expect(await EnglishGreeter.ref('ann').greet()).toBe('Hello, ann');
    });
    expect(await FrenchGreeter.ref('bea').greet()).toBe('Bonjour, bea');
    // Recovery rebuilds the concrete subclass the row names.
    expect(await (await redispatchWorkflowById(wfid)).getResult()).toBe('Hello, ann');
    expect(await DBOS.getWorkflowStatus(wfid)).toMatchObject({ objectName: 'EnglishGreeter', objectID: 'ann' });
    expect(await ConcreteListed.ref('c').run()).toBe('ConcreteListed');
  });

  test('a workflow ID in use on another object conflicts', async () => {
    const wfid = randomUUID();
    await DBOS.withNextWorkflowID(wfid, async () => {
      await Agent.ref('first').onMessage('x');
    });
    await expect(
      DBOS.withNextWorkflowID(wfid, async () => {
        await Agent.ref('second').onMessage('x');
      }),
    ).rejects.toThrow(DBOSConflictingWorkflowError);
  });

  test('a failing constructor fails the workflow and frees its partition', async () => {
    const ref = Flaky.ref('f');
    flaky.failing = true;
    const first = await DBOS.startWorkflow(ref, {
      queueName: mailbox,
      enqueueOptions: { queuePartitionKey: 'f' },
    }).handle(1);
    await expect(first.getResult()).rejects.toThrow(/dependency unavailable/);
    expect((await first.getStatus())?.status).toBe(StatusString.ERROR);

    flaky.failing = false;
    const second = await DBOS.startWorkflow(ref, {
      queueName: mailbox,
      enqueueOptions: { queuePartitionKey: 'f' },
    }).handle(2);
    expect(await second.getResult()).toBe(2);
    expect(await (await DBOS.forkWorkflow(first.workflowID, 0)).getResult()).toBe(1);
  });

  test('listing filters by object', async () => {
    const id = `list-${randomUUID()}`;
    const handles = [
      await DBOS.startWorkflow(Agent.ref(id)).onMessage('1'),
      await DBOS.startWorkflow(Agent.ref(id)).onMessage('2'),
      await DBOS.startWorkflow(Agent.ref(`${id}-other`)).onMessage('3'),
    ];
    await Promise.all(handles.map((h) => h.getResult()));
    const listed = await DBOS.listWorkflows({ objectName: 'Agent', objectID: id });
    expect(listed.map((w) => w.workflowID).sort()).toEqual([handles[0].workflowID, handles[1].workflowID].sort());
    expect((await DBOS.listWorkflows({ objectName: ['Agent'], objectID: [id, `${id}-other`] })).length).toBe(3);
    // An object ID alone matches objects of every type.
    await SupportAgent.ref(id).hello();
    const byID = await DBOS.listWorkflows({ objectID: id });
    expect(byID.map((w) => w.objectName)).toEqual(['Agent', 'Agent', 'SupportAgent']);
    // An empty list counts as unset.
    expect((await DBOS.listWorkflows({ objectName: [], objectID: id })).length).toBe(3);
    expect((await DBOS.listWorkflows({ objectName: 'Agent', objectID: [] })).length).toBeGreaterThanOrEqual(3);
  });

  test('batch enqueue takes a target for object and instance methods', async () => {
    const objectID = randomUUID();
    const configID = randomUUID();
    const prepared = [
      await prepareEnqueuedWorkflow(agentOnMessage, ['batch'], {
        queueName: plain,
        workflowID: objectID,
        target: Agent.ref('bt'),
      }),
      await prepareEnqueuedWorkflow(counterAdd, [7], {
        queueName: plain,
        workflowID: configID,
        target: counter,
      }),
    ];
    await enqueueWorkflows(prepared);
    expect(await DBOS.retrieveWorkflow(objectID).getResult()).toBe('bt:batch/bt');
    expect(await DBOS.retrieveWorkflow(configID).getResult()).toBe('counter-a:7');
    expect(await DBOS.getWorkflowStatus(objectID)).toMatchObject({ objectName: 'Agent', objectID: 'bt' });

    await expect(
      prepareEnqueuedWorkflow(agentOnMessage, ['x'], { queueName: plain, workflowID: randomUUID() }),
    ).rejects.toThrow(/without a target/);
    await expect(
      prepareEnqueuedWorkflow(agentOnMessage, ['x'], {
        queueName: plain,
        workflowID: randomUUID(),
        target: counter,
      }),
    ).rejects.toThrow(/must be enqueued with a durable object ref/);
    await expect(
      prepareEnqueuedWorkflow(counterAdd, [1], {
        queueName: plain,
        workflowID: randomUUID(),
        target: Agent.ref('x'),
      }),
    ).rejects.toThrow(/not a durable object method/);
    await retryUntilSuccess(async () => {
      expect((await DBOS.getWorkflowStatus(configID))?.status).toBe(StatusString.SUCCESS);
    });
  });

  test('state operations', async () => {
    const state = Store.ref(`ops-${randomUUID()}`).state;
    expect(await state.get('a')).toBeUndefined();
    expect(await state.get('a', 5)).toBe(5);
    await state.set('b', { x: 1 });
    await state.setMany({ a: 1, c: null });
    // A stored null is a value, not a missing key.
    expect(await state.get('c', 'default')).toBeNull();
    expect(await state.getMany(['a', 'b', 'missing'])).toEqual({ a: 1, b: { x: 1 } });
    expect(await state.keys()).toEqual(['a', 'b', 'c']);
    await state.clear('a');
    expect(await state.keys()).toEqual(['b', 'c']);
    await state.set('p', 'portable', { serializationType: 'portable' });
    expect(await state.get('p')).toBe('portable');
    await state.clearAll();
    expect(await state.keys()).toEqual([]);

    // Keys named like Object.prototype members are ordinary keys.
    expect(await state.get('constructor', 0)).toBe(0);
    expect(await state.getMany(['constructor', 'toString'])).toEqual({});
    await state.set('__proto__', 5);
    expect(await state.get('__proto__')).toBe(5);
    const many = await state.getMany(['__proto__']);
    expect(Object.keys(many)).toEqual(['__proto__']);
    expect(Object.getPrototypeOf(many)).toBe(Object.prototype);

    await expect(state.get('')).rejects.toThrow(/non-empty string/);
    await expect(state.getMany('a' as unknown as string[])).rejects.toThrow(/array of keys/);
    await expect(state.setMany({ '': 1 })).rejects.toThrow(/non-empty string/);
  });

  test('in a workflow, state operations are steps and reads replay', async () => {
    const store = Store.ref(`replay-${randomUUID()}`);
    await store.state.set('n', 1);
    const wfid = randomUUID();
    await DBOS.withNextWorkflowID(wfid, async () => {
      expect(await store.readThenWrite(2)).toBe(1);
    });
    expect((await DBOS.listWorkflowSteps(wfid))?.map((s) => s.name)).toEqual([
      'DBOS.objectState.get',
      'DBOS.objectState.set',
    ]);
    // A replay returns the recorded read and doesn't write again.
    await store.state.set('n', 99);
    expect(await (await redispatchWorkflowById(wfid)).getResult()).toBe(1);
    expect(await store.state.get('n')).toBe(99);
  });

  test('a __proto__ key survives a replayed getMany', async () => {
    const store = Store.ref(`proto-${randomUUID()}`);
    await store.state.set('__proto__', 1);
    const wfid = randomUUID();
    await DBOS.withNextWorkflowID(wfid, async () => {
      expect(await store.readKeys(['__proto__', 'constructor'])).toEqual(['__proto__']);
    });
    expect(await (await redispatchWorkflowById(wfid)).getResult()).toEqual(['__proto__']);
  });

  test('steps write state', async () => {
    const store = Store.ref(`step-${randomUUID()}`);
    expect(await store.stepWrites('v')).toBe('v');
    expect(await store.state.get('fromStep')).toBe('v');
  });

  test('refs travel by ID as arguments, results, step outputs and state values', async () => {
    const peer = Peer.ref('target');
    const wfid = randomUUID();
    const result = await DBOS.withNextWorkflowID(wfid, () => Peer.ref('sender').relay(peer));
    expect(result).toBeInstanceOf(Peer);
    expect(result.equals(peer)).toBe(true);
    // Rebuilt by ref(), so its live dependencies are new.
    expect(result.live).not.toBe(peer.live);

    // Enqueued, the argument is deserialized at dequeue; a replay rebuilds the recorded refs.
    const handle = await DBOS.startWorkflow(Peer.ref('sender2'), { queueName: plain }).relay(peer);
    expect((await handle.getResult()).equals(peer)).toBe(true);
    expect(((await (await redispatchWorkflowById(wfid)).getResult()) as Peer).equals(peer)).toBe(true);
  });

  test('a debouncer built before launch finds an object registered under another name', async () => {
    expect(await (await renamedDebouncer.debounce(randomUUID(), 100, 3)).getResult()).toBe(3);
  });

  test('an object type sets the serialization of its workflows and state', async () => {
    const run = `ser-${randomUUID()}`;
    const id = (name: string) => `${run}-${name}`;
    expect(await PortableBox.ref(id('direct')).put(1)).toBe(1);
    const queued = await DBOS.startWorkflow(PortableBox.ref(id('queued')), { queueName: plain }).put(2);
    expect(await queued.getResult()).toBe(2);
    expect(await PortableBox.ref(id('own-flag')).putNative(3)).toBe(3);
    expect(await PortableChild.ref(id('child')).put(4)).toBe(4);
    expect(await NativeChild.ref(id('native-child')).put(5)).toBe(5);
    const debouncer = new Debouncer({
      workflow: portablePut,
      target: PortableBox.ref(id('debounced')),
      startWorkflowParams: { queueName: plain },
    });
    expect(await (await debouncer.debounce('k', 100, 6)).getResult()).toBe(6);
    const prepared = await prepareEnqueuedWorkflow(portablePut, [7], {
      queueName: plain,
      workflowID: id('batch'),
      target: PortableBox.ref(id('batch')),
    });
    expect(prepared.serialization).toBe('portable_json');
    // Outside a workflow too, a write takes the object's format.
    await PortableBox.ref(id('outside')).state.set('v', 8);

    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    const formats = async (table: string, column: string) =>
      Object.fromEntries(
        (
          await sysdb.pool.query<{ k: string; serialization: string }>(
            `SELECT ${column} AS k, serialization FROM "${sysdb.schemaName}".${table} WHERE object_id LIKE $1`,
            [`${run}-%`],
          )
        ).rows.map((r) => [r.k.replace(`${run}-`, ''), r.serialization]),
      );
    const native = DBOSJSON.name();
    expect(await formats('workflow_status', 'object_id')).toEqual({
      direct: 'portable_json',
      queued: 'portable_json',
      'own-flag': native,
      child: 'portable_json',
      'native-child': native,
      debounced: 'portable_json',
    });
    expect(await formats('durable_object_state', `object_id || '/' || key`)).toEqual({
      'direct/v': 'portable_json',
      'direct/n': native,
      'queued/v': 'portable_json',
      'queued/n': native,
      'child/v': 'portable_json',
      'child/n': native,
      'native-child/v': native,
      'native-child/n': native,
      'debounced/v': 'portable_json',
      'debounced/n': native,
      'outside/v': 'portable_json',
    });
    expect(await PortableBox.ref(id('direct')).state.get('v')).toBe(1);
    // A portable object's state can't hold a ref.
    await expect(PortableBox.ref(id('refs')).state.set('peer', PortableBox.ref(id('direct')))).rejects.toThrow(
      /pass the object ID/,
    );
  });

  test('a dequeued run keeps the arguments its row stores, whatever the flag', async () => {
    // Stored natively, as a client or a schedule writes it, on a portable object.
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      const handle = await client.enqueue(
        { workflowName: 'isDate', queueName: plain, objectName: 'PortableBox', objectID: `date-${randomUUID()}` },
        new Date(),
      );
      expect(await handle.getResult()).toBe(true);
      const row = await DBOSExecutor.globalInstance!.systemDatabase.getWorkflowStatus(handle.workflowID);
      expect(row?.serialization).not.toBe('portable_json');
    } finally {
      await client.destroy();
    }
  });

  test('portable serialization refuses refs', async () => {
    await expect(Peer.ref('a').state.set('peer', Peer.ref('b'), { serializationType: 'portable' })).rejects.toThrow(
      /pass the object ID/,
    );
    await expect(Peer.ref('a').portableTake(Peer.ref('b'))).rejects.toThrow(/pass the object ID/);
  });

  test('renaming an application moves its state', async () => {
    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    const pg = new Client(getClientConfig(config.systemDatabaseUrl!));
    await pg.connect();
    try {
      const old = `old-${randomUUID()}`;
      const renamed = `new-${randomUUID()}`;
      await pg.query(
        `INSERT INTO dbos.durable_object_state (application_name, object_name, object_id, key, value)
         VALUES ($1, 'Store', 'x', 'k', '1')`,
        [old],
      );
      const counts = await sysdb.renameApplication(old, renamed);
      expect(counts.objectState).toBe(1);
      const { rows } = await pg.query<{ application_name: string }>(
        `SELECT application_name FROM dbos.durable_object_state WHERE application_name IN ($1, $2)`,
        [old, renamed],
      );
      expect(rows.map((r) => r.application_name)).toEqual([renamed]);
      // Adopting unclaimed rows moves no state: unclaimed rows hold none.
      expect(
        (await sysdb.renameApplication(undefined, `adopt-${randomUUID()}`, { adoptUnclaimedRows: true })).objectState,
      ).toBe(0);
    } finally {
      await pg.end();
    }
  });

  test('a client enqueues onto an object, and lists by object', async () => {
    const client = await DBOSClient.create({ systemDatabaseUrl: config.systemDatabaseUrl! });
    try {
      const handle = await client.enqueue(
        { queueName: plain, workflowName: 'onMessage', objectName: 'Agent', objectID: 'client' },
        'hi',
      );
      expect(await handle.getResult()).toBe('client:hi/client');
      expect(await handle.getStatus()).toMatchObject({ objectName: 'Agent', objectID: 'client' });
      const listed = await client.listWorkflows({ objectName: 'Agent', objectID: 'client' });
      expect(listed.map((w) => w.workflowID)).toContain(handle.workflowID);
      const queued = await client.listQueuedWorkflows({ objectName: 'Agent', objectID: 'client' });
      expect(queued.map((w) => w.workflowID)).not.toContain(handle.workflowID);

      const base = { queueName: plain, workflowName: 'onMessage' };
      await expect(client.enqueue({ ...base, objectName: 'Agent' }, 'x')).rejects.toThrow(/given together/);
      await expect(client.enqueue({ ...base, objectName: 'Agent', objectID: '' }, 'x')).rejects.toThrow(
        /cannot be empty/,
      );
      await expect(
        client.enqueue({ ...base, objectName: 'Agent', objectID: 'y', workflowClassName: 'Agent' }, 'x'),
      ).rejects.toThrow(/cannot be combined/);
    } finally {
      await client.destroy();
    }
  });
});

// Native state under an app serializer that keeps only JSON types.
const plainJSON = {
  name: () => 'custom_json',
  stringify: (value: unknown) => JSON.stringify(value),
  parse: (text: string | null | undefined): unknown => (text === null || text === undefined ? null : JSON.parse(text)),
};
const stamp = new Date('2026-01-01T12:30:00Z');

@DBOS.durableObject('NativeStamp', { serialization: 'native' })
class NativeStamp extends DurableObject {
  @DBOS.workflow()
  async read(): Promise<unknown[]> {
    await this.state.set('when', stamp);
    await this.state.set('label', 'plain', { serializationType: 'portable' });
    return [await this.state.get('when'), await this.state.getMany(['when', 'label']), await this.state.get('label')];
  }
}

describeUnlessSharded('durable object state under a custom serializer', () => {
  beforeAll(async () => {
    const config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
    config.serializer = plainJSON;
    DBOS.setConfig(config);
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
  });

  test('a natively stored value reads the same on replay', async () => {
    const wfid = randomUUID();
    const first = await DBOS.withNextWorkflowID(wfid, () => NativeStamp.ref('s').read());
    expect(first).toEqual([stamp, { when: stamp, label: 'plain' }, 'plain']);
    expect(await (await redispatchWorkflowById(wfid)).getResult()).toEqual(first);

    // A read holding a native value is checkpointed natively; one without stays in the app's format.
    const sysdb = DBOSExecutor.globalInstance!.systemDatabase;
    const { rows } = await sysdb.pool.query<{ function_name: string; serialization: string | null }>(
      `SELECT function_name, serialization FROM "${sysdb.schemaName}".operation_outputs WHERE workflow_uuid = $1 ORDER BY function_id`,
      [wfid],
    );
    const reads = rows.filter((r) => r.function_name.startsWith('DBOS.objectState.get')).map((r) => r.serialization);
    expect(reads).toEqual([DBOSJSON.name(), DBOSJSON.name(), null]);
  });
});

// Last: once registered, these classes refuse every launch.
describe('durable object workflow shadowing', () => {
  test('launch refuses a registered override of an inherited workflow', async () => {
    @DBOS.durableObject('ShadowBase')
    class ShadowBase extends DurableObject {
      @DBOS.workflow()
      async run(): Promise<void> {}
    }
    // Recovery of ShadowBase.run on a ShadowSub would find this override instead.
    @DBOS.durableObject('ShadowSub')
    class ShadowSub extends ShadowBase {
      @DBOS.workflow()
      override async run(): Promise<void> {
        await super.run();
      }
    }
    void ShadowSub;
    DBOS.setConfig(generateDBOSTestConfig());
    await expect(DBOS.launch()).rejects.toThrow(/Durable object ShadowSub shadows workflow ShadowBase.run/);
  });
});
