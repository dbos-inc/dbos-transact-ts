import { DBOS } from '../src';
import { DBOSConfig } from '../src/dbos-executor';
import { generateDBOSTestConfig, setUpDBOSTestSysDb } from './helpers';

describe('like-prefix-escape', () => {
  let config: DBOSConfig;

  const noop = DBOS.registerWorkflow(async () => Promise.resolve(), { name: 'likePrefixNoop' });

  beforeAll(() => {
    config = generateDBOSTestConfig();
    DBOS.setConfig(config);
  });

  beforeEach(async () => {
    await setUpDBOSTestSysDb(config);
    await DBOS.launch();
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('listWorkflows treats workflow_id_prefix literally', async () => {
    for (const workflowID of ['order_1', 'orderX1', 'pct%a', 'pctZZa', 'back\\a', 'backXa']) {
      await DBOS.withNextWorkflowID(workflowID, () => noop());
    }
    const ids = async (prefix: string | string[]) =>
      (await DBOS.listWorkflows({ workflow_id_prefix: prefix })).map((w) => w.workflowID).sort();

    // '_' must not match any single character
    expect(await ids('order_')).toEqual(['order_1']);
    // '%' must not match any sequence of characters
    expect(await ids('pct%')).toEqual(['pct%a']);
    // '\' must match a literal backslash
    expect(await ids('back\\')).toEqual(['back\\a']);
    expect(await ids(['order_', 'pct%'])).toEqual(['order_1', 'pct%a']);
  });

  test('listSchedules treats scheduleNamePrefix literally', async () => {
    for (const scheduleName of ['order_a', 'orderXa', 'pct%a', 'pctZZa']) {
      await DBOS.createSchedule({ scheduleName, workflowFn: noop, schedule: '0 0 * * *' });
    }
    const names = async (prefix: string | string[]) =>
      (await DBOS.listSchedules({ scheduleNamePrefix: prefix })).map((s) => s.scheduleName).sort();

    expect(await names('order_')).toEqual(['order_a']);
    expect(await names('pct%')).toEqual(['pct%a']);
    expect(await names(['order_', 'pct%'])).toEqual(['order_a', 'pct%a']);
  });
});
