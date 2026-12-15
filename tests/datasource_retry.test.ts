import { DBOSExecutor } from '../src/dbos-executor';
import {
  DataSourceTransactionOptions,
  DBOSStepAlreadyRecordedError,
  RecordedTransactionStep,
  runDataSourceTransaction,
} from '../src/datasource';
import { DBOSWorkflowCancelledError, DBOSWorkflowConflictError } from '../src/error';
import { dbRetryConfig } from '../src/utils';
import { SuperJSON } from 'superjson';

function pgError(code: string, message = `pg error ${code}`) {
  return Object.assign(new Error(message), { code });
}

const poolTimeout = () => new Error('timeout exceeded when trying to connect');

// A fake data source: an in-memory checkpoint table and a scripted sequence of attempt outcomes.
class FakeDataSource {
  recorded: RecordedTransactionStep | undefined;
  attempts = 0;
  bodyRuns = 0;
  recordErrorCalls = 0;
  checkFailures: Error[] = [];
  recordErrorFailures: Error[] = [];

  constructor(
    // Per attempt: where to fail, and with what; an empty script succeeds.
    readonly script: Array<{ at: 'start' | 'body' | 'commit'; error: Error }>,
  ) {}

  options(
    over: Partial<DataSourceTransactionOptions<string>> & { saveResults: boolean },
  ): DataSourceTransactionOptions<string> {
    return {
      workflowID: over.saveResults ? 'wf' : undefined,
      stepID: over.saveResults ? 1 : undefined,
      readOnly: false,
      checkExecution: () => {
        const failure = this.checkFailures.shift();
        return failure ? Promise.reject(failure) : Promise.resolve(this.recorded);
      },
      recordError: (error) => {
        this.recordErrorCalls++;
        const failure = this.recordErrorFailures.shift();
        if (failure) return Promise.reject(failure);
        if (this.recorded) return Promise.reject(new DBOSStepAlreadyRecordedError('wf', 1));
        this.recorded = { error };
        return Promise.resolve();
      },
      attempt: async (body) => {
        const step = this.script[this.attempts++];
        if (step?.at === 'start') throw step.error;
        const result = await body(() => {
          this.bodyRuns++;
          if (step?.at === 'body') return Promise.reject(step.error);
          return Promise.resolve('done');
        });
        if (step?.at === 'commit') {
          // A commit that landed, but whose acknowledgment was lost.
          if (over.saveResults) this.recorded = { output: SuperJSON.stringify(result) };
          throw step.error;
        }
        if (over.saveResults) this.recorded = { output: SuperJSON.stringify(result) };
        return result;
      },
      ...over,
    };
  }
}

describe('runDataSourceTransaction retries', () => {
  const savedBackoff = { ...dbRetryConfig };

  beforeAll(() => {
    dbRetryConfig.initialBackoffSec = 0.001;
    dbRetryConfig.maxBackoffSec = 0.002;
  });

  afterAll(() => {
    Object.assign(dbRetryConfig, savedBackoff);
  });

  afterEach(() => {
    DBOSExecutor.globalInstance = undefined;
  });

  test('retries a pool connect timeout before the transaction starts, without recording it', async () => {
    const ds = new FakeDataSource([{ at: 'start', error: poolTimeout() }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).resolves.toBe('done');
    expect(ds.attempts).toBe(2);
    expect(ds.recordErrorCalls).toBe(0);
  });

  test('retries a wrapped connection failure of the checkpoint lookup', async () => {
    const ds = new FakeDataSource([]);
    ds.checkFailures.push(new Error('Failed query: SELECT output', { cause: poolTimeout() }));
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).resolves.toBe('done');
    expect(ds.attempts).toBe(1);
  });

  test('retries a lost connection inside the user function', async () => {
    const ds = new FakeDataSource([
      { at: 'body', error: pgError('57P01', 'terminating connection due to administrator command') },
      { at: 'body', error: new Error('Connection terminated unexpectedly') },
    ]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).resolves.toBe('done');
    expect(ds.bodyRuns).toBe(3);
    expect(ds.recordErrorCalls).toBe(0);
  });

  test('records a generic network error from the user function instead of retrying it', async () => {
    const refused = Object.assign(new Error('connect ECONNREFUSED 10.0.0.1:443'), { code: 'ECONNREFUSED' });
    const ds = new FakeDataSource([{ at: 'body', error: refused }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).rejects.toThrow('ECONNREFUSED');
    expect(ds.bodyRuns).toBe(1);
    expect(ds.recorded?.error).toBeDefined();
  });

  test("retries a network error from the driver's own query inside the user function", async () => {
    const reset = () => Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET', query: 'SELECT 1' });
    const ds = new FakeDataSource([
      { at: 'body', error: reset() },
      { at: 'body', error: Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' }) },
    ]);
    const options = ds.options({ saveResults: true, isDriverQueryError: (e) => 'query' in (e as object) });
    await expect(runDataSourceTransaction(options)).rejects.toThrow('ECONNREFUSED');
    expect(ds.bodyRuns).toBe(2);
  });

  test('records an ordinary user error', async () => {
    const ds = new FakeDataSource([{ at: 'body', error: new Error('user failure') }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).rejects.toThrow('user failure');
    expect(ds.recorded?.error).toBeDefined();
  });

  test('replays the landed outcome after a recorded commit loses its connection', async () => {
    const ds = new FakeDataSource([{ at: 'commit', error: new Error('Connection terminated unexpectedly') }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).resolves.toBe('done');
    expect(ds.bodyRuns).toBe(1);
  });

  test('does not rerun an unrecorded write whose commit lost its connection', async () => {
    const ds = new FakeDataSource([{ at: 'commit', error: new Error('Connection terminated unexpectedly') }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: false }))).rejects.toThrow(
      'Connection terminated unexpectedly',
    );
    expect(ds.bodyRuns).toBe(1);
  });

  test('reruns a read-only transaction whose commit lost its connection', async () => {
    const ds = new FakeDataSource([{ at: 'commit', error: new Error('Connection terminated unexpectedly') }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: false, readOnly: true }))).resolves.toBe('done');
    expect(ds.bodyRuns).toBe(2);
  });

  test('retries a serialization failure anywhere', async () => {
    const ds = new FakeDataSource([{ at: 'commit', error: pgError('40001') }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: false }))).resolves.toBe('done');
    expect(ds.bodyRuns).toBe(2);
  });

  test('retries only the error insert when it loses its connection', async () => {
    const ds = new FakeDataSource([{ at: 'body', error: new Error('user failure') }]);
    ds.recordErrorFailures.push(poolTimeout());
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).rejects.toThrow('user failure');
    expect(ds.bodyRuns).toBe(1);
    expect(ds.recordErrorCalls).toBe(2);
    expect(ds.recorded?.error).toBeDefined();
  });

  test("retries the driver's own connection errors, and checks its hidden database error", async () => {
    const ds = new FakeDataSource([
      { at: 'start', error: Object.assign(new Error('pool timeout'), { code: 'P2024' }) },
      { at: 'body', error: Object.assign(new Error('raw query failed'), { code: 'P2010', meta: { code: '40001' } }) },
    ]);
    const options = ds.options({
      saveResults: true,
      isDriverRetriable: (e) => (e as { code?: unknown }).code === 'P2024',
      unwrapDriverError: (e) => (e as { meta?: unknown }).meta ?? e,
    });
    await expect(runDataSourceTransaction(options)).resolves.toBe('done');
    expect(ds.attempts).toBe(3);
  });

  test('stops retrying once the workflow is cancelled', async () => {
    const ds = new FakeDataSource([{ at: 'start', error: poolTimeout() }]);
    DBOSExecutor.globalInstance = {
      logger: { warn: () => {} },
      systemDatabase: { checkIfCanceled: (id: string) => Promise.reject(new DBOSWorkflowCancelledError(id)) },
    } as unknown as DBOSExecutor;
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).rejects.toThrow(
      DBOSWorkflowCancelledError,
    );
    expect(ds.attempts).toBe(1);
    expect(ds.recordErrorCalls).toBe(0);
  });

  test('throws a checkpoint lookup failure that is not transient, without running the transaction', async () => {
    const ds = new FakeDataSource([]);
    ds.checkFailures.push(new Error('permission denied for table transaction_completion'));
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).rejects.toThrow('permission denied');
    expect(ds.attempts).toBe(0);
  });

  test('rethrows a lost workflow ownership without recording it', async () => {
    const ds = new FakeDataSource([{ at: 'body', error: new DBOSWorkflowConflictError('wf') }]);
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).rejects.toThrow(
      DBOSWorkflowConflictError,
    );
    expect(ds.attempts).toBe(1);
    expect(ds.recordErrorCalls).toBe(0);
  });

  test('replays the outcome a concurrent execution recorded first', async () => {
    const ds = new FakeDataSource([]);
    const options = ds.options({
      saveResults: true,
      attempt: () => {
        ds.recorded = { output: SuperJSON.stringify('winner') };
        return Promise.reject(new DBOSStepAlreadyRecordedError('wf', 1));
      },
    });
    await expect(runDataSourceTransaction(options)).resolves.toBe('winner');
    expect(ds.recordErrorCalls).toBe(0);
  });

  test('keeps retrying when the cancellation check itself fails', async () => {
    const ds = new FakeDataSource([{ at: 'start', error: poolTimeout() }]);
    DBOSExecutor.globalInstance = {
      logger: { warn: () => {} },
      systemDatabase: { checkIfCanceled: () => Promise.reject(new Error('system database unreachable')) },
    } as unknown as DBOSExecutor;
    await expect(runDataSourceTransaction(ds.options({ saveResults: true }))).resolves.toBe('done');
    expect(ds.attempts).toBe(2);
  });

  test('waits for a user function the driver abandoned before retrying', async () => {
    const ds = new FakeDataSource([]);
    let abandonedFinished = false;
    let retryStartedAfterIt: boolean | undefined;
    const options = ds.options({
      saveResults: true,
      attempt: async (body) => {
        if (ds.attempts++ === 0) {
          // The driver gives up on the transaction while the user function is still running.
          void body(async () => {
            await new Promise((resolve) => setTimeout(resolve, 50));
            abandonedFinished = true;
            return 'late';
          }).catch(() => {});
          throw new Error('Connection terminated unexpectedly');
        }
        retryStartedAfterIt = abandonedFinished;
        return body(() => Promise.resolve('done'));
      },
    });
    await expect(runDataSourceTransaction(options)).resolves.toBe('done');
    expect(retryStartedAfterIt).toBe(true);
  });
});
