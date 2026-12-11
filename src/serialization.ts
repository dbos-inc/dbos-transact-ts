import { deserializeError, serializeError } from 'serialize-error';
import superjson from 'superjson';
import type { SuperJSONResult, JSONValue } from 'superjson/dist/types';
import { JsonValue, JsonWorkflowArgs, JsonWorkflowErrorData, PortableWorkflowError } from '../schemas/system_db_schema';
import { WorkflowSerializationFormat } from './workflow';
export { type JSONValue };

/**
 * Generic serializer interface for DBOS.
 * Implementations must be able to serialize any value to a string and deserialize it back.
 *
 * Both `stringify` and `parse` may return synchronously or asynchronously, so async-only
 * libraries can be used to encrypt/decrypt persisted values.
 */
export interface DBOSSerializer {
  /**
   * Return a name for the serialization format
   */
  name: () => string;

  /**
   * Serialize a value to a string.
   * @param value - The value to serialize
   * @returns The serialized string representation, or a Promise resolving to it
   */
  stringify(value: unknown): string | Promise<string>;

  /**
   * Deserialize a string back to a value.
   * @param text - A serialized string (potentially null or undefined)
   * @returns The deserialized value (or null if the input was null/undefined).
   *          Implementations may return a Promise; DBOS awaits the result.
   */
  parse(text: string | null | undefined): unknown;
}

export type SerializationRecipe<T, S extends JSONValue> = {
  name: string;
  isApplicable: (v: unknown) => v is T;
  serialize: (v: T) => S;
  deserialize: (s: S) => T;
};

export function registerSerializationRecipe<T, S extends JSONValue>(r: SerializationRecipe<T, S>) {
  superjson.registerCustom(r, r.name);
}

// Register Buffer transformer for SuperJSON
registerSerializationRecipe<Buffer, number[]>({
  isApplicable: (v): v is Buffer => Buffer.isBuffer(v),
  serialize: (v) => Array.from(v),
  deserialize: (v) => Buffer.from(v),
  name: 'Buffer',
});

// Constants for SuperJSON serialization marker
export const SERIALIZER_MARKER_KEY = '__dbos_serializer';
export const SERIALIZER_MARKER_VALUE = 'superjson';

// Type for our branded SuperJSON record with the marker
type DBOSBrandedSuperjsonRecord = SuperJSONResult & {
  [SERIALIZER_MARKER_KEY]: typeof SERIALIZER_MARKER_VALUE;
};

/**
 * Detects if a parsed object was serialized by our DBOSJSON with SuperJSON.
 * We check for our explicit marker to avoid ANY ambiguity with user data.
 * Also validates the object has the shape expected by superjson.deserialize().
 */
function isDBOSBrandedSuperjsonRecord(obj: unknown): obj is DBOSBrandedSuperjsonRecord {
  return (
    typeof obj === 'object' &&
    obj !== null &&
    SERIALIZER_MARKER_KEY in obj &&
    obj[SERIALIZER_MARKER_KEY] === SERIALIZER_MARKER_VALUE &&
    'json' in obj
  );
}

function sjstringify(value: unknown) {
  // Use SuperJSON for all new serialization
  const serialized = superjson.serialize(value);

  // Add our explicit marker to make detection unambiguous
  return JSON.stringify({
    ...serialized,
    [SERIALIZER_MARKER_KEY]: SERIALIZER_MARKER_VALUE,
  });
}

/** The default format: SuperJSON. */
export const DBOSJSON: {
  name: () => string;
  parse: (text: string | null | undefined) => unknown;
  stringify: (value: unknown) => string;
} = {
  name: () => 'js_superjson',

  parse: (text: string | null | undefined): unknown => {
    if (text === null || text === undefined) return null;

    const parsed: unknown = JSON.parse(text);
    if (!isDBOSBrandedSuperjsonRecord(parsed)) {
      throw new TypeError(
        `Value carries no ${SERIALIZER_MARKER_VALUE} marker, so it was not written by this serializer`,
      );
    }
    return superjson.deserialize(parsed);
  },
  stringify: sjstringify,
};

function portableJsonReplacer(_key: string, value: unknown): unknown {
  if (value instanceof Date) return value.toISOString();

  // A durable object ref has no portable form: other languages couldn't rebuild it.
  if (typeof value === 'object' && value !== null && Symbol.for('dbos.durableObject') in value) {
    throw new TypeError(
      'Durable object refs cannot be serialized under portable serialization; pass the object ID instead',
    );
  }

  if (typeof value === 'bigint') return value.toString(10);

  if (value instanceof Map) {
    // If keys are strings, represent as a plain JSON object.
    let allStringKeys = true;
    for (const k of value.keys()) {
      if (typeof k !== 'string') {
        allStringKeys = false;
        break;
      }
    }
    if (!allStringKeys) {
      throw new TypeError(`Attempt to do portable JSON serialization of a map with non-string keys`);
    }

    const obj: Record<string, unknown> = {};
    for (const [k, v] of value.entries()) obj[k as string] = v;
    return obj;
  }

  if (value instanceof Set) return Array.from(value.values());

  if (value instanceof Error) {
    return { name: value.name, message: value.message };
  }

  return value;
}

/**
 * DBOS Portable JSON serializer,
 *   should be something that can be implemented in any language.
 */
export const DBOSPortableJSON: {
  name: () => string;
  parse: (text: string | null) => unknown;
  stringify: (value: unknown) => string;
} = {
  name: () => 'portable_json',
  parse: (text: string | null) => {
    // eslint-disable-next-line @typescript-eslint/no-unsafe-return
    return text === null ? null : JSON.parse(text);
  },
  stringify: (value: unknown): string => {
    return JSON.stringify(value ?? null, portableJsonReplacer);
  },
};

// Serialization protection - for a serialized object, provide a replacement that gives clear errors
//  from called functions that will not be there after deserialization.

type PathToMember = Array<string | number | symbol>;
type AnyObject = { [key: string | symbol]: unknown };

/** The format a value is written in: the explicit choice, else the configured serializer's own. */
function serializationName(format: WorkflowSerializationFormat, serializer: DBOSSerializer): string {
  if (format === 'portable') return DBOSPortableJSON.name();
  if (format === 'native') return DBOSJSON.name();
  return serializer.name();
}

/**
 * Roundtrips `value` through serialization.  This doesn't preserve functions by default.
 *   So then, we recursively attach function stubs that throw clear errors, for any
 *   functions present on the original (own props + prototype methods) that
 *   aren't present as functions on the deserialized object.
 * The return is both the deserialized object and its serialized string.
 */
export async function serializeFunctionInputOutput<T>(
  value: T,
  path: PathToMember = [],
  serializer: DBOSSerializer,
  serializationType?: WorkflowSerializationFormat,
): Promise<{ deserialized: T; stringified: string; sername: string }> {
  return serializeFunctionInputOutputWithSerializer(
    value,
    path,
    serializer,
    serializationName(serializationType, serializer),
  );
}

export async function serializeFunctionInputOutputWithSerializer<T>(
  value: T,
  path: PathToMember = [],
  serializer: DBOSSerializer,
  serialization: string | null,
): Promise<{ deserialized: T; stringified: string; sername: string }> {
  for (const ser of [DBOSPortableJSON, DBOSJSON]) {
    if (serialization === ser.name()) {
      const stringified = ser.stringify(value);
      const deserialized = ser.parse(stringified) as T;
      if (isObjectish(deserialized)) {
        attachFunctionStubs(value as unknown as AnyObject, deserialized as unknown as AnyObject, path);
      }
      return { deserialized, stringified, sername: ser.name() };
    }
  }

  const sername = serializer.name();
  if (serialization && serialization !== sername) {
    throw new TypeError(
      `Serializer provided (${sername}) is not compatible with the required serialization (${serialization})`,
    );
  }
  const stringified = await serializer.stringify(value);
  const deserialized = (await serializer.parse(stringified)) as T;
  if (serializer.name() === DBOSJSON.name() && isObjectish(deserialized)) {
    attachFunctionStubs(value as unknown as AnyObject, deserialized as unknown as AnyObject, path);
  }
  return { deserialized, stringified, sername };
}

// Walks original & deserialized in lockstep and attaches stubs for missing functions.
function attachFunctionStubs(original: AnyObject, deserialized: AnyObject, path: PathToMember = []): void {
  // Avoid infinite cycles
  const seen = new WeakSet<object>();
  const pairQueue: Array<{ o: AnyObject; d: AnyObject; p: PathToMember }> = [{ o: original, d: deserialized, p: path }];

  while (pairQueue.length) {
    const { o, d, p } = pairQueue.pop()!;
    if (seen.has(o)) continue;
    seen.add(o);
    // ref() rebuilt this durable object, live dependencies and all, so nothing in it needs a stub.
    if (Symbol.for('dbos.durableObject') in o) continue;

    // Collect function keys from the original
    for (const key of collectFunctionKeys(o)) {
      if (!(key in d)) {
        defineThrowingStub(d, key, p);
      }
    }

    // Recurse into child properties (plain objects & arrays, but not maps/sets)
    for (const key of getAllKeys(o)) {
      try {
        const childO = o[key];
        const childD = d[key];

        if (!shouldRecurse(childO, childD)) continue;

        pairQueue.push({ o: childO, d: childD as AnyObject, p: [...p, key] });
      } catch {
        // Ignore property accessors that throw
      }
    }

    // Map/Set values
    if (o instanceof Map && d instanceof Map) {
      for (const [k, vO] of o as Map<unknown, unknown>) {
        const vD = (d as Map<unknown, unknown>).get(k);
        if (shouldRecurse(vO, vD)) {
          const step = isIndexableKey(k) ? String(k) : '[MapValue]';
          pairQueue.push({ o: vO, d: vD as AnyObject, p: [...p, step] });
        }
      }
    }
    if (o instanceof Set && d instanceof Set) {
      const arrO = Array.from(o as Set<unknown>);
      const arrD = Array.from(d as Set<unknown>);
      for (let i = 0; i < Math.min(arrO.length, arrD.length); i++) {
        const vO = arrO[i];
        const vD = arrD[i];
        if (shouldRecurse(vO, vD)) {
          pairQueue.push({ o: vO, d: vD as AnyObject, p: [...p, i] });
        }
      }
    }
  }
}

function isObjectish(v: unknown): v is object {
  return (typeof v === 'object' && v !== null) || typeof v === 'function';
}

function defineThrowingStub(target: AnyObject, key: string | symbol, path: PathToMember) {
  const stub = function (this: unknown, ..._args: unknown[]) {
    throw new Error(
      `Attempted to call '${String(
        key,
      )}' at path ${formatPath(path)} on an object that is a serialized function input our output value. ` +
        `Functions are not preserved through serialization; see 'DBOS.registerSerialization'. `,
    );
  };

  try {
    Object.defineProperty(target, key, {
      value: stub,
      configurable: true,
      writable: false,
      enumerable: false,
    });
  } catch {
    // Fall back to assignment
    target[key] = stub;
  }
}

function shouldRecurse(a: unknown, b: unknown): a is object & NonNullable<AnyObject> {
  if (!a || !b) return false;
  if (typeof a !== 'object' || typeof b !== 'object') return false;
  // Avoid recursing into special non-plain objects (Date, RegExp, etc.)
  const bad = [Date, RegExp, WeakMap, WeakSet, ArrayBuffer, DataView];
  if (bad.some((t) => a instanceof t)) return false;
  return true;
}

function getAllKeys(obj: object): Array<string | symbol> {
  const names = Object.getOwnPropertyNames(obj);
  const syms = Object.getOwnPropertySymbols(obj);
  return [...names, ...syms];
}

function collectFunctionKeys(obj: object): Array<string | symbol> {
  const keys = new Set<string | symbol>();
  // Own props
  for (const k of getAllKeys(obj)) {
    const d = Object.getOwnPropertyDescriptor(obj, k);
    if (d && 'value' in d && typeof d.value === 'function') keys.add(k);
  }
  // Prototype chain methods (so we also stub class methods lost after deserialization)
  let proto = Object.getPrototypeOf(obj) as unknown;
  while (proto && proto !== Object.prototype) {
    for (const k of Object.getOwnPropertyNames(proto)) {
      if (k === 'constructor') continue;
      const d = Object.getOwnPropertyDescriptor(proto, k);
      if (d && 'value' in d && typeof d.value === 'function') keys.add(k);
    }
    proto = Object.getPrototypeOf(proto);
  }
  return Array.from(keys);
}

function formatPath(path: PathToMember): string {
  if (path.length === 0) return '(root)';
  return path
    .map((seg) =>
      typeof seg === 'number'
        ? `[${seg}]`
        : typeof seg === 'symbol'
          ? `[${String(seg)}]`
          : /^<?[A-Za-z_$][A-Za-z0-9_$]*>?$/.test(seg)
            ? `.${seg}`
            : `[${JSON.stringify(seg)}]`,
    )
    .join('')
    .replace(/^\./, '');
}

function isIndexableKey(k: unknown): k is string | number {
  return typeof k === 'string' || typeof k === 'number';
}

export async function deserializeValue(
  serializedValue: string | null,
  serialization: string | null,
  serializer: DBOSSerializer,
): Promise<unknown> {
  if (serialization === DBOSPortableJSON.name()) {
    return DBOSPortableJSON.parse(serializedValue);
  }
  if (serialization === DBOSJSON.name()) {
    return DBOSJSON.parse(serializedValue);
  }
  // A checkpoint recorded without an explicit format was written by the configured serializer.
  if (!serialization || serialization === serializer.name()) {
    return await serializer.parse(serializedValue);
  }
  throw new TypeError(`Value deserialization type ${serialization} is not available`);
}

export async function deserializePositionalArgs(
  serializedValue: string | null,
  serialization: string | null,
  serializer: DBOSSerializer,
): Promise<unknown[]> {
  const parsed = await deserializeValue(serializedValue, serialization, serializer);
  // The portable form wraps the arguments in a record; every other format stores the array itself.
  return serialization === DBOSPortableJSON.name()
    ? ((parsed as JsonWorkflowArgs).positionalArgs ?? [])
    : (parsed as unknown[]);
}

// serializeError skips the non-enumerable `cause` and `AggregateError.errors`, so walk them explicitly.
function serializeErrorWithCause(value: unknown, ancestors: Set<object> = new Set()): unknown {
  if (!(value instanceof Error)) return serializeError(value);
  if (ancestors.has(value)) return '[Circular]';
  const out = serializeError(value);
  if (typeof out === 'object' && out !== null) addNestedErrors(out, value, ancestors);
  return out;
}

// An enumerable `errors` array (e.g. DBOSMaxStepRetriesError) keeps serializeError's copy; its Error entries gain their causes.
function addNestedErrors(record: Record<string, unknown>, value: Error, ancestors: Set<object>) {
  ancestors.add(value);
  if (value.cause !== undefined) record.cause = serializeErrorWithCause(value.cause, ancestors);
  const errors = (value as { errors?: unknown }).errors;
  if (Array.isArray(errors)) {
    const copied = record.errors;
    if (Array.isArray(copied)) {
      errors.forEach((e: unknown, i) => {
        const entry: unknown = copied[i];
        if (e instanceof Error && !ancestors.has(e) && typeof entry === 'object' && entry !== null) {
          addNestedErrors(entry as Record<string, unknown>, e, ancestors);
        }
      });
    } else if (value instanceof AggregateError) {
      record.errors = errors.map((e: unknown) => serializeErrorWithCause(e, ancestors));
    }
  }
  ancestors.delete(value);
}

function isSerializedErrorLike(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const record = value as Record<string, unknown>;
  return typeof record.message === 'string' || typeof record.name === 'string';
}

function reviveNestedError(value: unknown): unknown {
  return isSerializedErrorLike(value) ? deserializeErrorWithCause(value) : value;
}

function defineHiddenProperty(target: object, property: string, value: unknown) {
  Object.defineProperty(target, property, { value, enumerable: false, writable: true, configurable: true });
}

function deserializeErrorWithCause(value: unknown): Error {
  const err = deserializeError(value);
  if (value instanceof Error || !isSerializedErrorLike(value)) return err;
  reviveNestedErrors(err, value);
  return err;
}

// Outside AggregateError, `errors` entries keep deserializeError's plain-object shape and only gain their causes.
function reviveNestedErrors(target: object, value: Record<string, unknown>) {
  if (value.cause !== undefined) defineHiddenProperty(target, 'cause', reviveNestedError(value.cause));
  if (!Array.isArray(value.errors)) return;
  if (value.name === 'AggregateError') {
    defineHiddenProperty(target, 'errors', value.errors.map(reviveNestedError));
    return;
  }
  const revived = (target as { errors?: unknown }).errors;
  if (!Array.isArray(revived)) return;
  value.errors.forEach((raw: unknown, i) => {
    const entry: unknown = revived[i];
    if (isSerializedErrorLike(raw) && typeof entry === 'object' && entry !== null) reviveNestedErrors(entry, raw);
  });
}

/**
 * Decode a recorded error and return it, whatever its format; only a decode failure throws.
 * A portable-format error comes back as a `PortableWorkflowError`.
 */
export async function reviveResError(
  serializedValue: string | null,
  serialization: string | null,
  serializer: DBOSSerializer,
): Promise<Error> {
  const parsed = await deserializeValue(serializedValue, serialization, serializer);
  // The portable form carries a language-neutral record rather than a serialized Error.
  if (serialization === DBOSPortableJSON.name()) {
    return portableError(parsed as JsonWorkflowErrorData);
  }
  return deserializeErrorWithCause(parsed);
}

function portableError(errdata: JsonWorkflowErrorData): PortableWorkflowError {
  return new PortableWorkflowError(errdata.message, errdata.name, errdata.code, errdata.data);
}

function isPortableErrorData(value: unknown): value is JsonWorkflowErrorData {
  const record = value as Partial<JsonWorkflowErrorData> | null;
  return (
    typeof record === 'object' &&
    record !== null &&
    typeof record.name === 'string' &&
    typeof record.message === 'string'
  );
}

export async function deserializeResError(
  serializedValue: string | null,
  serialization: string | null,
  serializer: DBOSSerializer,
): Promise<Error> {
  const err = await reviveResError(serializedValue, serialization, serializer);
  // A portable-format error is thrown rather than returned.
  if (serialization === DBOSPortableJSON.name()) throw err;
  return err;
}

// Attempt to deserialize a value, but if it fails, retun the raw string.
// Used for "best-effort" in introspection methods which may encounter
// old undeserializable data.
export async function safeParse(serializer: DBOSSerializer, val: string, serialization: string | null) {
  try {
    return await deserializeValue(val, serialization, serializer);
  } catch (e) {
    return val;
  }
}

export async function safeParsePositionalArgs(
  serializer: DBOSSerializer,
  val: string | null,
  serialization: string | null,
) {
  try {
    return await deserializePositionalArgs(val, serialization, serializer);
  } catch (e) {
    return val;
  }
}

export async function safeParseError(serializer: DBOSSerializer, val: string, serialization: string | null) {
  try {
    if (serialization === DBOSPortableJSON.name()) {
      // Listed, not thrown. A value that is not an error's record is listed as stored.
      const parsed = await deserializeValue(val, serialization, serializer);
      return isPortableErrorData(parsed) ? portableError(parsed) : new Error(val);
    }
    return await reviveResError(val, serialization, serializer);
  } catch (e) {
    return new Error(val);
  }
}

export async function serializeValue(
  value: unknown,
  serializer: DBOSSerializer,
  serializationFormat: WorkflowSerializationFormat,
): Promise<{ serializedValue: string | null; serialization: string | null }> {
  if (serializationFormat === 'portable') {
    return {
      serializedValue: DBOSPortableJSON.stringify(value),
      serialization: DBOSPortableJSON.name(),
    };
  }
  if (serializationFormat === 'native') {
    return {
      serializedValue: DBOSJSON.stringify(value),
      serialization: DBOSJSON.name(),
    };
  }
  return {
    serializedValue: await serializer.stringify(value),
    serialization: serializer.name(),
  };
}

export async function serializeArgs(
  positionalArgs: unknown[] | undefined,
  namedArgs: { [key: string]: unknown } | undefined,
  serializer: DBOSSerializer,
  serializationFormat: WorkflowSerializationFormat,
): Promise<{ serializedValue: string | null; serialization: string | null }> {
  if (serializationFormat === 'portable') {
    return {
      serializedValue: DBOSPortableJSON.stringify({ positionalArgs, namedArgs }),
      serialization: DBOSPortableJSON.name(),
    };
  }
  if (namedArgs) {
    throw new TypeError(`Serialization format '${serializationFormat}' does not currently support named args.`);
  }
  if (serializationFormat === 'native') {
    return {
      serializedValue: DBOSJSON.stringify(positionalArgs),
      serialization: DBOSJSON.name(),
    };
  }
  return {
    serializedValue: await serializer.stringify(positionalArgs),
    serialization: serializer.name(),
  };
}

export async function serializeResError(
  err: Error,
  serializer: DBOSSerializer,
  serializationType: WorkflowSerializationFormat,
): Promise<{ serializedValue: string | null; serialization: string | null }> {
  return serializeResErrorWithSerializer(err, serializer, serializationName(serializationType, serializer));
}

export async function serializeResErrorWithSerializer(
  err: Error,
  serializer: DBOSSerializer,
  serialization: string | null,
): Promise<{ serializedValue: string | null; serialization: string | null }> {
  if (serialization === DBOSPortableJSON.name()) {
    return {
      serializedValue: DBOSPortableJSON.stringify({
        name: err.name,
        message: err.message,
        code: (err as { code?: unknown }).code,
        data: (err as { data?: JsonValue }).data,
      }),
      serialization: DBOSPortableJSON.name(),
    };
  }
  if (serialization === DBOSJSON.name()) {
    return {
      serializedValue: DBOSJSON.stringify(serializeErrorWithCause(err)),
      serialization: DBOSJSON.name(),
    };
  }
  return {
    serializedValue: await serializer.stringify(serializeErrorWithCause(err)),
    serialization: serializer.name(),
  };
}
