import type { PoolClient } from 'pg';
import { DBOS, runTransactionalInternalStep } from './dbos';
import { DBOSExecutor } from './dbos-executor';
import { ensureDBOSIsLaunched } from './decorators';
import { DBOSError } from './error';
import { DBOSJSON, deserializeValue, serializeValue } from './serialization';
import type { StepConfig } from './step';
import type { ObjectStateRow, ObjectStateWrite } from './system_database';
import type { WorkflowConfig, WorkflowSerializationFormat } from './workflow';

/** The registered identity of a durable object type. */
export interface DurableObjectInfo {
  readonly name: string;
  readonly serialization?: WorkflowSerializationFormat;
}

// Types registered by DBOS.registerDurableObject or @DBOS.durableObject, by class and by name.
const objectInfoByClass: Map<object, DurableObjectInfo> = new Map();
const objectClassesByName: Map<string, DurableObjectClass> = new Map();

// The identity ref() hands to the DurableObject constructor of the class it is building.
let pendingIdentity: { cls: object; objectName: string; objectID: string } | undefined;

/** A concrete class extending DurableObject. */
export type DurableObjectClass<T extends DurableObject = DurableObject> = (new () => T) &
  Pick<typeof DurableObject, 'ref' | 'prototype'>;

/** A class extending DurableObject that registration accepts: an abstract base too, whose subclasses inherit its workflows. */
export type RegistrableDurableObjectClass<T extends DurableObject = DurableObject> = (abstract new () => T) &
  Pick<typeof DurableObject, 'ref' | 'prototype'>;

/** The names of a type's methods that return a promise. */
export type AsyncMethodKeys<T> = {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [K in keyof T]: T[K] extends (...args: any[]) => Promise<unknown> ? K : never;
}[keyof T];

/** Registration of a durable object type: its name, and which of its methods are workflows and steps. */
export interface DurableObjectConfig<T extends DurableObject> {
  /** The type's name; required, and unique across durable objects and registered classes. */
  name: string;
  /** Methods to register as workflows, with their configuration. */
  workflows?: { [K in AsyncMethodKeys<T>]?: WorkflowConfig };
  /** Methods to register as steps, with their configuration. */
  steps?: { [K in AsyncMethodKeys<T>]?: StepConfig & { name?: string } };
  /** How its workflows and state are serialized when they name no format; a subclass inherits it. */
  serialization?: WorkflowSerializationFormat;
}

/** Options for writing durable object state. */
export interface DurableObjectStateOptions {
  /** How to serialize the values; if unset, the format the object's type was registered with, else the application's serializer. */
  serializationType?: WorkflowSerializationFormat;
}

// The prefix of the step names state operations record inside a workflow.
const STATE_STEP = 'DBOS.objectState.';

function checkKey(key: unknown): asserts key is string {
  if (typeof key !== 'string' || key === '') {
    throw new DBOSError('A durable object state key must be a non-empty string');
  }
}

/**
 * A durable object's key/value state. Each value is durable once its write returns, and the last write wins.
 * Inside a workflow, every operation is a step, so reads replay their recorded values.
 */
export class DurableObjectState {
  // The object's format, for a write that names none.
  readonly #serialization: WorkflowSerializationFormat;

  constructor(
    readonly objectName: string,
    readonly objectID: string,
    serialization?: WorkflowSerializationFormat,
  ) {
    this.#serialization = serialization;
  }

  /** The value stored under `key`, or `defaultValue` (else undefined) if none is. */
  get<T>(key: string): Promise<T | undefined>;
  get<T>(key: string, defaultValue: T): Promise<T>;
  async get<T>(key: string, defaultValue?: T): Promise<T | undefined> {
    checkKey(key);
    // Recorded as whether the key was set, so a replay tells an unset key from a stored null.
    const found = await this.#read('get', async (client, sawNative) => {
      const entry = (await this.#readEntries([key], client, sawNative)).find(([k]) => k === key);
      return entry ? { present: true, value: entry[1] } : { present: false };
    });
    return found.present ? (found.value as T) : defaultValue;
  }

  /** The values stored under `keys`, read at one point in time; unset keys are omitted. */
  async getMany(keys: string[]): Promise<Record<string, unknown>> {
    if (typeof keys === 'string' || !Array.isArray(keys)) {
      throw new DBOSError('getMany takes an array of keys, not a single key');
    }
    keys.forEach(checkKey);
    const wanted = [...keys];
    // Recorded as entries: a serialized object would drop a key such as __proto__ on replay.
    const entries = await this.#read('getMany', (client, sawNative) => this.#readEntries(wanted, client, sawNative));
    // fromEntries defines own properties, so a __proto__ key stays a key instead of setting the prototype.
    return Object.fromEntries(entries);
  }

  /** The keys that are set, sorted. */
  async keys(): Promise<string[]> {
    return await this.#read('keys', (client) =>
      getSystemDatabase().getObjectStateKeys(this.objectName, this.objectID, client),
    );
  }

  /** Store `value` under `key`. */
  async set<T>(key: string, value: T, options?: DurableObjectStateOptions): Promise<void> {
    checkKey(key);
    await this.#write('set', { [key]: value }, undefined, false, options?.serializationType ?? this.#serialization);
  }

  /** Store every value in one transaction, so readers see all of them or none. */
  async setMany(values: Record<string, unknown>, options?: DurableObjectStateOptions): Promise<void> {
    if (values === null || typeof values !== 'object' || Array.isArray(values)) {
      throw new DBOSError('setMany takes an object of keys and values');
    }
    Object.keys(values).forEach(checkKey);
    await this.#write('setMany', { ...values }, undefined, false, options?.serializationType ?? this.#serialization);
  }

  /** Remove the value stored under `key`, if any. */
  async clear(key: string): Promise<void> {
    checkKey(key);
    await this.#write('clear', undefined, [key], false, undefined);
  }

  /** Remove every value of this object. */
  async clearAll(): Promise<void> {
    await this.#write('clearAll', undefined, undefined, true, undefined);
  }

  async #readEntries(
    keys: string[],
    client: PoolClient | undefined,
    sawNative: () => void,
  ): Promise<[string, unknown][]> {
    const rows = await getSystemDatabase().getObjectState(this.objectName, this.objectID, keys, client);
    const serializer = DBOSExecutor.globalInstance!.serializer;
    const entries: [string, unknown][] = [];
    for (const row of rows) {
      if (row.serialization === DBOSJSON.name()) sawNative();
      entries.push([row.key, await deserializeValue(row.value, row.serialization, serializer)]);
    }
    return entries;
  }

  #read<T>(op: string, read: (client: PoolClient | undefined, sawNative: () => void) => Promise<T>): Promise<T> {
    ensureDBOSIsLaunched('durable object state');
    let native = false;
    // In a workflow, the read and its checkpoint commit together; elsewhere it is a plain read.
    // A native value is checkpointed natively: the app's serializer may not encode what it decoded to.
    return runTransactionalInternalStep(
      (client) =>
        read(client, () => {
          native = true;
        }),
      STATE_STEP + op,
      () => (native ? DBOSJSON : undefined),
    );
  }

  async #write(
    op: string,
    values: Record<string, unknown> | undefined,
    clearKeys: string[] | undefined,
    clearAll: boolean,
    serializationType: WorkflowSerializationFormat,
  ): Promise<void> {
    ensureDBOSIsLaunched('durable object state');
    const serialize = async (): Promise<ObjectStateWrite> => {
      const serializer = DBOSExecutor.globalInstance!.serializer;
      const rows: ObjectStateRow[] = [];
      for (const [key, value] of Object.entries(values ?? {})) {
        const ser = await serializeValue(value, serializer, serializationType);
        rows.push({ key, value: ser.serializedValue, serialization: ser.serialization });
      }
      return { values: rows, clearKeys, clearAll };
    };
    // A step's write checks, in its own transaction, that the step's workflow still owns it.
    if (DBOS.isWithinWorkflow() && DBOS.isInStep()) {
      const workflowID = DBOS.workflowID;
      const write = await serialize();
      await getSystemDatabase().writeObjectState(this.objectName, this.objectID, write, undefined, workflowID);
      return;
    }
    // Values are serialized inside the step, so its ID is claimed before any await.
    await runTransactionalInternalStep(async (client) => {
      await getSystemDatabase().writeObjectState(this.objectName, this.objectID, await serialize(), client);
      return undefined;
    }, STATE_STEP + op);
  }
}

function getSystemDatabase() {
  return DBOSExecutor.globalInstance!.systemDatabase;
}

/**
 * Base class for durable objects: register a subclass with `DBOS.registerDurableObject` or
 * `@DBOS.durableObject(name)`, and get instances with `ref(objectID)`.
 */
export abstract class DurableObject {
  // Recognized by the portable serializer, which refuses refs, without importing this module.
  get [Symbol.for('dbos.durableObject')](): true {
    return true;
  }

  readonly #objectName: string;
  readonly #objectID: string;
  #state: DurableObjectState | undefined;

  constructor() {
    const identity = pendingIdentity;
    // Only the class ref() is building takes the identity, so code before a subclass's super() can't take it.
    if (identity === undefined || identity.cls !== new.target) {
      throw new DBOSError(
        `${new.target.name} is a durable object and cannot be constructed directly; use ${new.target.name}.ref(objectID)`,
      );
    }
    pendingIdentity = undefined;
    this.#objectName = identity.objectName;
    this.#objectID = identity.objectID;
  }

  /** Return the instance of this durable object with the given ID; reads no database. */
  static ref<T extends DurableObject>(this: new () => T, objectID: string): T {
    const info = objectInfoByClass.get(this);
    if (info === undefined) {
      throw new DBOSError(
        `${this.name} must be registered with DBOS.registerDurableObject or @DBOS.durableObject before it can be used`,
      );
    }
    if (typeof objectID !== 'string' || objectID === '') {
      throw new DBOSError('A durable object ID must be a non-empty string');
    }
    // Restored afterwards, so a ref() made before a subclass's super() leaves the outer one's identity intact.
    const outer = pendingIdentity;
    pendingIdentity = { cls: this, objectName: info.name, objectID };
    try {
      return new this();
    } finally {
      pendingIdentity = outer;
    }
  }

  /** The name this durable object type was registered under. */
  get objectName(): string {
    return this.#objectName;
  }

  /** This object's ID. */
  get objectID(): string {
    return this.#objectID;
  }

  /** This object's key/value state. */
  get state(): DurableObjectState {
    this.#state ??= new DurableObjectState(this.#objectName, this.#objectID, objectSerialization(this.constructor));
    return this.#state;
  }

  /** Whether `other` refers to the same durable object: same type, name and ID. */
  equals(other: unknown): boolean {
    return (
      other instanceof DurableObject &&
      other.constructor === this.constructor &&
      other.objectName === this.#objectName &&
      other.objectID === this.#objectID
    );
  }
}

/** The durable object type registered for exactly this class, if any. */
export function getDurableObjectInfo(cls: object): DurableObjectInfo | undefined {
  return objectInfoByClass.get(cls);
}

/** The class registered under a durable object name, if any. */
export function getDurableObjectClass(name: string): DurableObjectClass | undefined {
  return objectClassesByName.get(name);
}

/** The names of every registered durable object type. */
export function registeredDurableObjectNames(): string[] {
  return [...objectClassesByName.keys()];
}

/** The format a durable object type, or its nearest registered base, sets; undefined if none does. */
export function objectSerialization(cls: object): WorkflowSerializationFormat {
  for (let c: object | null = cls; c && c !== DurableObject; c = Object.getPrototypeOf(c) as object | null) {
    const serialization = objectInfoByClass.get(c)?.serialization;
    if (serialization !== undefined) return serialization;
  }
  return undefined;
}

export function recordDurableObject(
  cls: RegistrableDurableObjectClass,
  name: string,
  serialization?: WorkflowSerializationFormat,
): void {
  objectInfoByClass.set(cls, { name, serialization });
  // Abstract only to the compiler: rows name only the concrete types ref() builds.
  objectClassesByName.set(name, cls as DurableObjectClass);
}

export function clearDurableObjects(): void {
  objectInfoByClass.clear();
  objectClassesByName.clear();
}
