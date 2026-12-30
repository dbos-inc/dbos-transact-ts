import { InMemorySpanExporter, ReadableSpan, SimpleSpanProcessor, SpanProcessor } from '@opentelemetry/sdk-trace-base';
import { NodeTracerProvider } from './nodetraceprovider';
import { DBOS } from '../src';
import { context, trace, SpanStatusCode } from '@opentelemetry/api';
import { isTraceContextWorking } from '../src/telemetry/traces';
import { AddressInfo } from 'net';
import http from 'http';
import { globalParams } from '../src/utils';
import { randomUUID } from 'node:crypto';
import { translateDbosConfig } from '../src/config';
import type { DBOSLocalCtx } from '../src/context';
import { DBOSExecutor } from '../src/dbos-executor';
import { DBOSWorkflowCancelledError, DBOSWorkflowConflictError } from '../src/error';
import type { DBOSSerializer } from '../src/serialization';
import { Event, generateDBOSTestConfig, reexecuteWorkflowById, setUpDBOSTestSysDb } from './helpers';

async function tracedStep() {
  return Promise.resolve();
}

async function doSomethingTraced_internal() {
  const span = trace.getSpan(context.active());
  if (span) {
    span.setAttribute('my-lib.didSomething', true);
  }
  if (globalParams.tracingEnabled) {
    expect(DBOS.span).toBe(trace.getSpan(context.active()));
  }
  await DBOS.runStep(tracedStep, { name: 'tracedStep' });
  return Promise.resolve('Done');
}

const doSomethingTraced = DBOS.registerWorkflow(doSomethingTraced_internal);

function createApp() {
  return http.createServer((req, res) => {
    void (async () => {
      const path = new URL(req.url ?? '/', 'http://localhost').pathname;

      const handle = async () => {
        if (req.method === 'GET' && path === '/test') {
          await doSomethingTraced();
          res.statusCode = 200;
          res.end('OK');
        } else {
          res.statusCode = 404;
          res.end('Not Found');
        }
      };

      if (trace.getSpan(context.active())) {
        await handle();
        return;
      }

      const tracer = trace.getTracer('manual');
      const span = tracer.startSpan(`manual-span-for-${req.method} ${path}`);

      try {
        await context.with(trace.setSpan(context.active(), span), async () => {
          await handle();
          if (res.statusCode >= 400) {
            span.setStatus({ code: SpanStatusCode.ERROR, message: res.statusMessage });
          } else {
            span.setStatus({ code: SpanStatusCode.OK });
          }
        });
      } catch (err) {
        span.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
        if (!res.writableEnded) {
          res.statusCode = 500;
          res.end();
        }
      } finally {
        span.end();
      }
    })().catch(() => {
      // Koa answered every handler throw with a 500; without this the socket would hang.
      if (!res.writableEnded) {
        res.statusCode = 500;
        res.end();
      }
    });
  });
}

function getParentSpanID(span: ReadableSpan) {
  const ctx = span.parentSpanContext;
  return ctx ? ctx.spanId : undefined;
}

describe('trace spans propagate', () => {
  const memoryExporter = new InMemorySpanExporter();

  beforeAll(async () => {
    const provider = new NodeTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(memoryExporter)],
    });
    provider.register();
    DBOS.setConfig({ name: 'trace-span-propagate', enableOTLP: true });
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
    trace.disable();
    context.disable();
  });

  test('from-outside-into-DBOS-calls', async () => {
    expect(isTraceContextWorking()).toBe(true);

    const app = createApp();
    const server = app.listen(0);

    const { port } = server.address() as AddressInfo;

    const res = await fetch(`http://localhost:${port}/test`);

    expect(res.status).toBe(200);
    server.close();

    const spans = memoryExporter.getFinishedSpans();
    expect(spans.length).toBe(5);

    console.debug(
      spans.map((span) => ({
        name: span.name,
        traceId: span.spanContext().traceId,
        spanId: span.spanContext().spanId,
        parentSpanId: getParentSpanID(span),
        attributes: span.attributes,
      })),
    );

    // First two spans are probes, ignore them
    const stepSpan = spans[2];
    const workflowspan = spans[3];
    const httpSpan = spans[4];
    expect(getParentSpanID(stepSpan)).toBe(workflowspan?.spanContext().spanId);
    expect(stepSpan?.spanContext().traceId).toBe(workflowspan?.spanContext().traceId);
    expect(getParentSpanID(workflowspan)).toBe(httpSpan?.spanContext().spanId);
    expect(workflowspan?.spanContext().traceId).toBe(httpSpan?.spanContext().traceId);
    expect(workflowspan.attributes['my-lib.didSomething']).toBeTruthy();
  });
});

describe('disable-otlp', () => {
  const memoryExporter = new InMemorySpanExporter();

  beforeAll(async () => {
    const provider = new NodeTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(memoryExporter)],
    });
    provider.register();
    DBOS.setConfig({ name: 'trace-span-propagate' });
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
    trace.disable();
    context.disable();
  });

  test('disable-otlp', async () => {
    expect(isTraceContextWorking()).toBe(false);

    const app = createApp();
    const server = app.listen(0);

    const { port } = server.address() as AddressInfo;

    const res = await fetch(`http://localhost:${port}/test`);

    expect(res.status).toBe(200);
    server.close();

    // With OTLP disabled, only the HTTP span is present
    const spans = memoryExporter.getFinishedSpans();
    expect(spans.length).toBe(1);
  });
});

describe('external-provider-span-propagation', () => {
  const memoryExporter = new InMemorySpanExporter();

  beforeAll(async () => {
    const provider = new NodeTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(memoryExporter)],
    });
    provider.register();
    DBOS.setConfig({ name: 'external-provider-test', tracingEnabled: true });
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
    trace.disable();
    context.disable();
  });

  test('spans-flow-through-external-provider', async () => {
    expect(isTraceContextWorking()).toBe(true);

    const app = createApp();
    const server = app.listen(0);

    const { port } = server.address() as AddressInfo;

    const res = await fetch(`http://localhost:${port}/test`);

    expect(res.status).toBe(200);
    server.close();

    const spans = memoryExporter.getFinishedSpans();
    const realSpans = spans.filter((s) => s.name !== 'probe');
    expect(realSpans.length).toBe(3);

    const stepSpan = realSpans[0];
    const workflowSpan = realSpans[1];
    const httpSpan = realSpans[2];

    expect(getParentSpanID(stepSpan)).toBe(workflowSpan?.spanContext().spanId);
    expect(stepSpan?.spanContext().traceId).toBe(workflowSpan?.spanContext().traceId);
    expect(getParentSpanID(workflowSpan)).toBe(httpSpan?.spanContext().spanId);
    expect(workflowSpan?.spanContext().traceId).toBe(httpSpan?.spanContext().traceId);
  });
});

describe('dbos-standalone-tracing', () => {
  beforeAll(async () => {
    // No external provider — DBOS sets up its own BasicTracerProvider and context manager
    DBOS.setConfig({ name: 'standalone-tracing-test', enableOTLP: true });
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
    trace.disable();
    context.disable();
  });

  test('context-propagation-works', () => {
    expect(isTraceContextWorking()).toBe(true);
  });

  test('workflows-produce-real-spans', async () => {
    const result = await doSomethingTraced();
    expect(result).toBe('Done');
  });
});

const spanChild = DBOS.registerWorkflow(async () => Promise.resolve(), { name: 'spanChild' });
const spanParent = DBOS.registerWorkflow(
  async (childID: string) => {
    await (await DBOS.startWorkflow(spanChild, { workflowID: childID })()).getResult();
  },
  { name: 'spanParent' },
);

// A span that never ends is never exported, and tracers that export whole traces then drop the caller's trace too.
describe('workflow-span-only-for-runs', () => {
  const memoryExporter = new InMemorySpanExporter();
  const startedSpans: ReadableSpan[] = [];
  const startTracker: SpanProcessor = {
    onStart: (span) => void startedSpans.push(span),
    onEnd: () => {},
    forceFlush: () => Promise.resolve(),
    shutdown: () => Promise.resolve(),
  };

  beforeAll(async () => {
    const provider = new NodeTracerProvider({
      spanProcessors: [startTracker, new SimpleSpanProcessor(memoryExporter)],
    });
    provider.register();
    const config = { ...generateDBOSTestConfig(), tracingEnabled: true };
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
    trace.disable();
    context.disable();
  });

  // [started, ended] workflow spans for this workflow ID.
  function spanCounts(workflowID: string) {
    const matches = (s: ReadableSpan) => s.attributes['operationUUID'] === workflowID;
    return [startedSpans.filter(matches).length, memoryExporter.getFinishedSpans().filter(matches).length];
  }

  test('enqueue', async () => {
    // Nothing dequeues from this queue, so the workflow does not run here.
    const handle = await DBOS.startWorkflow(spanChild, { queueName: 'span-test-unserved' })();
    expect(spanCounts(handle.workflowID)).toEqual([0, 0]);
  });

  test('start-of-an-existing-workflow', async () => {
    const workflowID = randomUUID();
    await (await DBOS.startWorkflow(spanChild, { workflowID })()).getResult();
    await DBOS.startWorkflow(spanChild, { workflowID })();
    expect(spanCounts(workflowID)).toEqual([1, 1]);
  });

  test('replayed-child-start', async () => {
    const parentID = randomUUID();
    const childID = randomUUID();
    await (await DBOS.startWorkflow(spanParent, { workflowID: parentID })(childID)).getResult();
    expect(spanCounts(childID)).toEqual([1, 1]);

    await (await reexecuteWorkflowById(parentID)).getResult();
    expect(spanCounts(childID)).toEqual([1, 1]);
  });
});

let durableAttemptCalls = 0;
const durableAttemptStep = DBOS.registerStep(
  async () => {
    durableAttemptCalls++;
    if (durableAttemptCalls < 3) throw new Error(`fail ${durableAttemptCalls}`);
    return Promise.resolve('ok');
  },
  { name: 'durableAttemptStep', durableRetries: true, retriesAllowed: true, intervalSeconds: 0, maxAttempts: 3 },
);
const durableAttemptWorkflow = DBOS.registerWorkflow(async () => durableAttemptStep(), {
  name: 'durableAttemptWorkflow',
});

describe('durable-retry-attempt-spans', () => {
  const memoryExporter = new InMemorySpanExporter();

  beforeAll(async () => {
    const provider = new NodeTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(memoryExporter)],
    });
    provider.register();
    const config = { ...generateDBOSTestConfig(), tracingEnabled: true };
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
    await DBOS.launch();
  });

  afterAll(async () => {
    await DBOS.shutdown();
    trace.disable();
    context.disable();
  });

  test('one-span-per-attempt', async () => {
    memoryExporter.reset();
    await expect(durableAttemptWorkflow()).resolves.toBe('ok');

    const spans = memoryExporter
      .getFinishedSpans()
      .filter((s) => s.name === 'durableAttemptStep')
      .sort((a, b) => a.startTime[0] - b.startTime[0] || a.startTime[1] - b.startTime[1]);
    // Each retried attempt's span fails with its own error; the last one succeeds.
    expect(spans.map((s) => s.status.code)).toEqual([SpanStatusCode.ERROR, SpanStatusCode.ERROR, SpanStatusCode.OK]);
    expect(spans.slice(0, 2).map((s) => s.status.message)).toEqual(['fail 1', 'fail 2']);
  });
});

const gatedCancelControls = new Map<string, { started: Event; release: Event }>();
const gatedCancelWorkflow = DBOS.registerWorkflow(
  async (controlID: string) => {
    const ctrl = gatedCancelControls.get(controlID)!;
    return await DBOS.runStep(
      async () => {
        ctrl.started.set();
        await ctrl.release.wait();
        return 'ok';
      },
      { name: 'gatedCancelStep' },
    );
  },
  { name: 'gatedCancelWorkflow' },
);

describe('step-span-ended-on-outcome-failure', () => {
  describe('workflow cancelled while step runs', () => {
    const memoryExporter = new InMemorySpanExporter();
    const startedSpans: ReadableSpan[] = [];
    const startTracker: SpanProcessor = {
      onStart: (span) => void startedSpans.push(span),
      onEnd: () => {},
      forceFlush: () => Promise.resolve(),
      shutdown: () => Promise.resolve(),
    };

    beforeAll(async () => {
      const provider = new NodeTracerProvider({
        spanProcessors: [startTracker, new SimpleSpanProcessor(memoryExporter)],
      });
      provider.register();
      const config = { ...generateDBOSTestConfig(), tracingEnabled: true };
      await setUpDBOSTestSysDb(config);
      DBOS.setConfig(config);
      await DBOS.launch();
    });

    afterAll(async () => {
      await DBOS.shutdown();
      trace.disable();
      context.disable();
    });

    test('ends step span with ERROR when workflow is cancelled during step execution', async () => {
      memoryExporter.reset();
      startedSpans.length = 0;

      const controlID = randomUUID();
      const ctrl = { started: new Event(), release: new Event() };
      gatedCancelControls.set(controlID, ctrl);
      try {
        const handle = await DBOS.startWorkflow(gatedCancelWorkflow)(controlID);
        await ctrl.started.wait();
        await DBOS.cancelWorkflow(handle.workflowID);
        ctrl.release.set();
        await expect(handle.getResult()).rejects.toThrow(DBOSWorkflowCancelledError);

        const started = startedSpans.filter(
          (s) => s.attributes['operationUUID'] === handle.workflowID && s.name === 'gatedCancelStep',
        );
        const finished = memoryExporter
          .getFinishedSpans()
          .filter((s) => s.attributes['operationUUID'] === handle.workflowID && s.name === 'gatedCancelStep');
        expect(started).toHaveLength(1);
        expect(finished).toHaveLength(1);
        expect(finished[0].status.code).toBe(SpanStatusCode.ERROR);
        expect(finished[0].status.message).toContain('no longer owned by this execution');
      } finally {
        ctrl.release.set();
        gatedCancelControls.delete(controlID);
      }
    });
  });

  describe('post-execution failure paths', () => {
    const memoryExporter = new InMemorySpanExporter();
    let prevTracingEnabled: boolean;
    let prevExecutor: DBOSExecutor | undefined;

    beforeAll(() => {
      prevTracingEnabled = globalParams.tracingEnabled;
      prevExecutor = DBOSExecutor.globalInstance;
      const provider = new NodeTracerProvider({
        spanProcessors: [new SimpleSpanProcessor(memoryExporter)],
      });
      provider.register();
      globalParams.tracingEnabled = true;
    });

    afterAll(() => {
      globalParams.tracingEnabled = prevTracingEnabled;
      DBOSExecutor.globalInstance = prevExecutor;
      trace.disable();
      context.disable();
    });

    async function runWithFailingOutcome(opts: {
      stepFn: () => Promise<string>;
      recordFailure?: () => Promise<void>;
      serializer?: DBOSSerializer;
    }) {
      memoryExporter.reset();
      const executor = new DBOSExecutor(
        translateDbosConfig({
          name: 'step-span-outcome-failure',
          serializer: opts.serializer,
          useListenNotify: false,
        }),
      );
      jest.spyOn(executor.systemDatabase, 'getOperationResultAndThrowIfCancelled').mockResolvedValue(undefined);
      jest.spyOn(executor.systemDatabase, 'watchForCancellation').mockReturnValue({
        signal: new AbortController().signal,
        cancelled: false,
        release: () => {},
      });
      jest
        .spyOn(executor.systemDatabase, 'recordOperationResult')
        .mockImplementation(() => (opts.recordFailure ? opts.recordFailure() : Promise.resolve()));

      const wfid = randomUUID();
      const lctx: DBOSLocalCtx = { workflowId: wfid, ownerXid: 'owner-1' };
      try {
        await executor.callStepFunctionAt(0, lctx, opts.stepFn, 'testStep', { retriesAllowed: false }, null);
        throw new Error('Expected callStepFunctionAt to reject');
      } finally {
        await executor.destroy();
      }
    }

    test('ends step span with ERROR when recording step output fails', async () => {
      const conflict = new DBOSWorkflowConflictError('wf-1');
      await expect(
        runWithFailingOutcome({
          stepFn: () => Promise.resolve('ok'),
          recordFailure: () => Promise.reject(conflict),
        }),
      ).rejects.toThrow(DBOSWorkflowConflictError);

      const spans = memoryExporter.getFinishedSpans().filter((s) => s.name === 'testStep');
      expect(spans).toHaveLength(1);
      expect(spans[0].status.code).toBe(SpanStatusCode.ERROR);
      expect(spans[0].status.message).toContain(conflict.message);
    });

    test('ends step span with ERROR when recording step error fails', async () => {
      const conflict = new DBOSWorkflowConflictError('wf-2');
      await expect(
        runWithFailingOutcome({
          stepFn: () => Promise.reject(new Error('step boom')),
          recordFailure: () => Promise.reject(conflict),
        }),
      ).rejects.toThrow(DBOSWorkflowConflictError);

      const spans = memoryExporter.getFinishedSpans().filter((s) => s.name === 'testStep');
      expect(spans).toHaveLength(1);
      expect(spans[0].status.code).toBe(SpanStatusCode.ERROR);
      expect(spans[0].status.message).toContain(conflict.message);
    });

    function throwingSerializer(name: string, message: string): DBOSSerializer {
      return {
        name: () => name,
        stringify: () => {
          throw new Error(message);
        },
        parse: (text) => JSON.parse(text ?? 'null') as unknown,
      };
    }

    test('ends step span with ERROR when serializing step output throws', async () => {
      await expect(
        runWithFailingOutcome({
          stepFn: () => Promise.resolve('ok'),
          serializer: throwingSerializer('throwing-output-serializer', 'output serialize boom'),
        }),
      ).rejects.toThrow('output serialize boom');

      const spans = memoryExporter.getFinishedSpans().filter((s) => s.name === 'testStep');
      expect(spans).toHaveLength(1);
      expect(spans[0].status.code).toBe(SpanStatusCode.ERROR);
      expect(spans[0].status.message).toBe('output serialize boom');
    });

    test('ends step span with ERROR when serializing step error throws', async () => {
      await expect(
        runWithFailingOutcome({
          stepFn: () => Promise.reject(new Error('step boom')),
          serializer: throwingSerializer('throwing-error-serializer', 'error serialize boom'),
        }),
      ).rejects.toThrow('error serialize boom');

      const spans = memoryExporter.getFinishedSpans().filter((s) => s.name === 'testStep');
      expect(spans).toHaveLength(1);
      expect(spans[0].status.code).toBe(SpanStatusCode.ERROR);
      expect(spans[0].status.message).toBe('error serialize boom');
    });

    test('ends step span with ERROR on non-Error rejection', async () => {
      await expect(
        runWithFailingOutcome({
          stepFn: () => Promise.resolve('ok'),
          // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors
          recordFailure: () => Promise.reject(undefined),
        }),
      ).rejects.toBeUndefined();

      const spans = memoryExporter.getFinishedSpans().filter((s) => s.name === 'testStep');
      expect(spans).toHaveLength(1);
      expect(spans[0].status.code).toBe(SpanStatusCode.ERROR);
      expect(spans[0].status.message).toBe('undefined');
    });
  });
});
