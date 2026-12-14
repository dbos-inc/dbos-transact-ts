import { randomUUID } from 'crypto';
import { Client } from 'pg';
import { DBOS, DBOSClient, StatusString } from '../src';
import { DBOSConfig, DBOSExecutor } from '../src/dbos-executor';
import { globalParams } from '../src/utils';
import * as enterprise from '../src/enterprise';
import type { AutoUpgradePass, ConductorConnection } from '../src/enterprise';

class FakeConductor implements ConductorConnection {
  start() {}
  stop() {
    return Promise.resolve();
  }
}

class FakePass implements AutoUpgradePass {
  run() {
    return Promise.resolve(0);
  }
  close() {
    return Promise.resolve();
  }
}
import { generateDBOSTestConfig, recoverPendingWorkflows, setUpDBOSTestSysDb, testUnlessSharded } from './helpers';

describe('test-app-version', () => {
  let config: DBOSConfig;

  beforeEach(async () => {
    config = generateDBOSTestConfig();
    await setUpDBOSTestSysDb(config);
    DBOS.setConfig(config);
  });

  afterEach(async () => {
    await DBOS.shutdown();
  });

  test('test-app-version-stability', async () => {
    function isHex(s: string): boolean {
      const hexChars = '0123456789abcdefABCDEF';
      return [...s].every((c) => hexChars.includes(c));
    }

    class TestAppVersionStability {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    // Verify the app version is correctly set to a hex string
    await DBOS.launch();
    await expect(TestAppVersionStability.testWorkflow()).resolves.toEqual(0);
    const appVersion = DBOS.applicationVersion;
    expect(appVersion.length).toBeGreaterThan(0);
    expect(isHex(appVersion)).toBe(true);
    await DBOS.shutdown();

    // Verify stability -- the same source produces the same app version
    expect(DBOS.applicationVersion).toEqual(appVersion);
    await DBOS.launch();
    expect(DBOS.applicationVersion).toEqual(appVersion);
    await expect(TestAppVersionStability.testWorkflow()).resolves.toEqual(0);

    // Verify that changing the workflow source changes the app version
    await DBOS.shutdown();

    class AnotherWorkflow {
      @DBOS.workflow()
      static async anotherWorkflow() {
        return Promise.resolve(1);
      }
    }

    await DBOS.launch();
    expect(DBOS.applicationVersion.length).toBeGreaterThan(0);
    expect(DBOS.applicationVersion).not.toEqual(appVersion);
    await expect(AnotherWorkflow.anotherWorkflow()).resolves.toEqual(1);

    // Verify that app version can be set
    await DBOS.shutdown();
    config = generateDBOSTestConfig();
    const test_version = 'test_version';
    config.applicationVersion = test_version;
    DBOS.setConfig(config);
    await DBOS.launch();
    expect(DBOS.applicationVersion).toBe(test_version);
  });

  test('test-app-version-recovery', async () => {
    class TestAppVersionRecovery {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    // Complete the workflow, then set its status to PENDING
    await DBOS.shutdown();
    await DBOS.launch();
    const handle = await DBOS.startWorkflow(TestAppVersionRecovery).testWorkflow();
    await expect(handle.getResult()).resolves.toEqual(0);
    await DBOSExecutor.globalInstance?.systemDatabase.setWorkflowStatus(handle.workflowID, StatusString.PENDING, true);

    // Shutdown and restart with the same source code, verify it recovers correctly. Set status to PENDING again
    process.env.DBOS__VMID = 'test-app-version-recovery';
    await DBOS.shutdown();
    await DBOS.launch();
    let handles = await recoverPendingWorkflows();
    expect(handles.length).toBe(1);
    expect(handles[0].workflowID).toBe(handle.workflowID);
    await expect(handles[0].getResult()).resolves.toEqual(0);
    await DBOSExecutor.globalInstance?.systemDatabase.setWorkflowStatus(handle.workflowID, StatusString.PENDING, true);

    // Shutdown and restart with different source code
    const oldVersion = DBOS.applicationVersion;
    await DBOS.shutdown();
    class YetAnotherWorkflow {
      @DBOS.workflow()
      static async anotherWorkflow() {
        return Promise.resolve(1);
      }
    }
    await DBOS.launch();
    expect(DBOS.applicationVersion).not.toEqual(oldVersion);

    // Startup recovery covers only its own version, so the old workflow is still pending
    const pending = await DBOS.getWorkflowStatus(handle.workflowID);
    expect(pending?.status).toBe(StatusString.PENDING);
    expect(pending?.executorId).toBe('test-app-version-recovery');

    // Explicit recovery re-enqueues it on its own version, which this process does not run
    handles = await recoverPendingWorkflows(['test-app-version-recovery']);
    expect(handles.map((h) => h.workflowID)).toEqual([handle.workflowID]);
    const requeued = await DBOS.getWorkflowStatus(handle.workflowID);
    expect(requeued?.status).toBe(StatusString.ENQUEUED);
    expect(requeued?.applicationVersion).toBe(oldVersion);
    await expect(YetAnotherWorkflow.anotherWorkflow()).resolves.toEqual(1);
  });

  test('test-recover-workflows-any-version', async () => {
    class TestRecoverWorkflowsVersion {
      @DBOS.workflow()
      static async target(x: string) {
        return Promise.resolve(x);
      }
    }

    const queueName = 'recover-any-version';
    const launch = async (version: string) => {
      await DBOS.shutdown();
      config.applicationVersion = version;
      DBOS.setConfig(config);
      await DBOS.launch();
      await DBOS.registerQueue(queueName, { globalConcurrency: 1, onConflict: 'always_update' });
    };
    const client = new Client({ connectionString: config.systemDatabaseUrl });
    await client.connect();
    const pendingOnQueue = async () => {
      const { rows } = await client.query<{ count: string }>(
        `SELECT count(*) AS count FROM dbos.workflow_status WHERE queue_name = $1 AND status = $2`,
        [queueName, StatusString.PENDING],
      );
      return Number(rows[0].count);
    };

    try {
      await launch('v1');
      const wfid = randomUUID();
      const handle = await DBOS.startWorkflow(TestRecoverWorkflowsVersion, { workflowID: wfid, queueName }).target(
        'v1',
      );
      await expect(handle.getResult()).resolves.toBe('v1');
      await client.query(
        `UPDATE dbos.workflow_status SET status=$1, executor_id=$2, queue_name=$3 WHERE workflow_uuid=$4`,
        [StatusString.PENDING, 'dead-executor', queueName, wfid],
      );

      // A v2 process recovers the dead executor's v1 workflow, freeing the queue's only slot
      await launch('v2');
      await expect(pendingOnQueue()).resolves.toBe(1);
      const handles = await DBOS.recoverWorkflows(['dead-executor']);
      expect(handles.map((h) => h.workflowID)).toEqual([wfid]);
      await expect(pendingOnQueue()).resolves.toBe(0);

      // v2 runs its own work but skips the older v1 workflow ahead of it
      const v2Handle = await DBOS.startWorkflow(TestRecoverWorkflowsVersion, { queueName }).target('v2');
      await expect(v2Handle.getResult()).resolves.toBe('v2');
      const stat = await DBOS.getWorkflowStatus(wfid);
      expect(stat?.status).toBe(StatusString.ENQUEUED);
      expect(stat?.applicationVersion).toBe('v1');

      // A v1 process runs it
      await launch('v1');
      await expect(DBOS.retrieveWorkflow(wfid).getResult()).resolves.toBe('v1');
    } finally {
      await client.end();
    }
  });

  test('test-setting-app-version', async () => {
    class TestSettingAppVersion {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    // Reset DBOS with a set version and executor ID
    const testVersion = randomUUID();
    const testExecutorID = randomUUID();
    config.applicationVersion = testVersion;
    config.executorID = testExecutorID;
    await DBOS.shutdown();
    DBOS.setConfig(config);
    await DBOS.launch();

    // Run a workflow
    const handle = await DBOS.startWorkflow(TestSettingAppVersion).testWorkflow();
    await expect(handle.getResult()).resolves.toEqual(0);
    const status = await handle.getStatus();

    // Verify those values are set on workflows
    expect(status?.applicationVersion).toBe(testVersion);
    expect(status?.executorId).toBe(testExecutorID);
  });

  // The stand-in package has no sharded system database.
  testUnlessSharded('test-setting-executor-id', async () => {
    const originalVMID = process.env.DBOS__VMID;
    const originalCloud = globalParams.dbosCloud;
    const originalSysDbUrl = process.env.DBOS_SYSTEM_DATABASE_URL;
    // The executor ID is core's to assign; the Conductor client itself is not under test here.
    const load = jest.spyOn(enterprise, 'load').mockReturnValue({
      ConductorWebsocket: FakeConductor,
      ConductorClient: class {} as unknown as enterprise.ConductorClientFactory,
      AutoUpgradePass: FakePass,
      ShardedSystemDatabase: class {} as unknown as enterprise.ShardedSystemDatabaseFactory,
      Suspend: class {} as unknown as enterprise.SuspendFactory,
      ExternalStorage: class {} as unknown as enterprise.ExternalStorageFactory,
      Archiver: class {} as unknown as enterprise.ArchiverFactory,
      readArchivedWorkflow: () => Promise.resolve(() => Promise.resolve()),
    });
    try {
      // An empty DBOS__VMID is an unset one
      process.env.DBOS__VMID = '';
      await DBOS.launch();
      expect(DBOS.executorID).toBe('local');
      await DBOS.shutdown();

      // Conductor assigns its own executor ID off DBOS Cloud
      process.env.DBOS__VMID = 'cloud-vm';
      await DBOS.launch({ conductorKey: 'test-key', conductorURL: 'ws://127.0.0.1:1' });
      expect(DBOS.executorID).not.toBe('cloud-vm');
      await DBOS.shutdown();

      // On DBOS Cloud the platform names the process, and a key passed in code is not used
      // DBOS Cloud supplies the system database through the environment
      process.env.DBOS_SYSTEM_DATABASE_URL = config.systemDatabaseUrl;
      globalParams.dbosCloud = true;
      await DBOS.launch({ conductorKey: 'test-key', conductorURL: 'ws://127.0.0.1:1' });
      expect(DBOS.executorID).toBe('cloud-vm');
    } finally {
      load.mockRestore();
      globalParams.dbosCloud = originalCloud;
      if (originalVMID === undefined) {
        delete process.env.DBOS__VMID;
      } else {
        process.env.DBOS__VMID = originalVMID;
      }
      if (originalSysDbUrl === undefined) {
        delete process.env.DBOS_SYSTEM_DATABASE_URL;
      } else {
        process.env.DBOS_SYSTEM_DATABASE_URL = originalSysDbUrl;
      }
    }
  });

  test('test-version-registration-on-launch', async () => {
    class _TestVersionReg {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    // Launch with a specific version
    const v1 = 'version-reg-v1';
    config.applicationVersion = v1;
    await DBOS.shutdown();
    DBOS.setConfig(config);
    await DBOS.launch();

    // The version should be registered and be the latest
    const latest = await DBOS.getLatestApplicationVersion();
    expect(latest.versionName).toBe(v1);

    const versions = await DBOS.listApplicationVersions();
    expect(versions.length).toBeGreaterThanOrEqual(1);
    expect(versions[0].versionName).toBe(v1);
    expect(versions[0].versionId).toBeDefined();
    expect(versions[0].versionTimestamp).toBeGreaterThan(0);
    expect(versions[0].createdAt).toBeGreaterThan(0);
  });

  test('test-list-and-set-latest-version', async () => {
    class _TestListVersions {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    // Launch with version v1
    const v1 = 'list-versions-v1';
    config.applicationVersion = v1;
    await DBOS.shutdown();
    DBOS.setConfig(config);
    await DBOS.launch();

    // Shutdown and launch with version v2
    const v2 = 'list-versions-v2';
    await DBOS.shutdown();
    config = generateDBOSTestConfig();
    config.applicationVersion = v2;
    DBOS.setConfig(config);
    await DBOS.launch();

    // v2 should be the latest (launched most recently)
    // Both should appear in the list
    const versions = await DBOS.listApplicationVersions();
    const versionNames = versions.map((v) => v.versionName);
    expect(versionNames).toContain(v1);
    expect(versionNames).toContain(v2);
    expect(versions[0].versionName).toBe(v2);

    const latest = await DBOS.getLatestApplicationVersion();
    expect(latest.versionName).toBe(v2);

    // Set v1 back as latest
    await DBOS.setLatestApplicationVersion(v1);
    const latestAgain = await DBOS.getLatestApplicationVersion();
    expect(latestAgain.versionName).toBe(v1);
  });

  test('test-idempotent-version-creation', async () => {
    class _TestIdempotent {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    const v1 = 'idempotent-v1';
    config.applicationVersion = v1;
    await DBOS.shutdown();
    DBOS.setConfig(config);
    await DBOS.launch();

    // Creating the same version again should be a no-op (relaunch with same version)
    const versionsBefore = await DBOS.listApplicationVersions();
    const v1Count = versionsBefore.filter((v) => v.versionName === v1).length;
    expect(v1Count).toBe(1);

    await DBOS.shutdown();
    config = generateDBOSTestConfig();
    config.applicationVersion = v1;
    DBOS.setConfig(config);
    await DBOS.launch();

    const versionsAfter = await DBOS.listApplicationVersions();
    const v1CountAfter = versionsAfter.filter((v) => v.versionName === v1).length;
    expect(v1CountAfter).toBe(1);
  });

  test('test-client-version-api', async () => {
    class _TestClientVersions {
      @DBOS.workflow()
      static async testWorkflow() {
        return Promise.resolve(0);
      }
    }

    // Launch with a version
    const v1 = 'client-version-v1';
    config.applicationVersion = v1;
    await DBOS.shutdown();
    DBOS.setConfig(config);
    await DBOS.launch();

    // Create a client and test version API
    const client = await DBOSClient.create({
      systemDatabaseUrl: config.systemDatabaseUrl!,
    });
    try {
      const versions = await client.listApplicationVersions();
      expect(versions.length).toBeGreaterThanOrEqual(1);
      expect(versions.map((v) => v.versionName)).toContain(v1);

      const latest = await client.getLatestApplicationVersion();
      expect(latest.versionName).toBe(v1);

      // Shutdown and launch with v2, then verify via client
      const v2 = 'client-version-v2';
      await DBOS.shutdown();
      config = generateDBOSTestConfig();
      config.applicationVersion = v2;
      DBOS.setConfig(config);
      await DBOS.launch();

      const latestAfter = await client.getLatestApplicationVersion();
      expect(latestAfter.versionName).toBe(v2);

      // Set v1 back as latest via client
      await client.setLatestApplicationVersion(v1);
      const latestReverted = await client.getLatestApplicationVersion();
      expect(latestReverted.versionName).toBe(v1);
    } finally {
      await client.destroy();
    }
  });

  test('test-enqueue-with-custom-version', async () => {
    class TestEnqueueVersion {
      @DBOS.workflow()
      static async versionedWorkflow() {
        await Promise.resolve();
        return 42;
      }
    }

    const v1 = 'enqueue-v1';
    const v2 = 'enqueue-v2';

    // Launch on v1
    config.applicationVersion = v1;
    await DBOS.shutdown();
    DBOS.setConfig(config);
    await DBOS.launch();
    const queue = await DBOS.registerQueue('version-enqueue-queue', { onConflict: 'always_update' });

    // Enqueue a workflow targeting v2
    const handle = await DBOS.startWorkflow(TestEnqueueVersion, {
      queueName: queue.name,
      enqueueOptions: { applicationVersion: v2 },
    }).versionedWorkflow();

    // The workflow should be enqueued but not dequeued by v1
    const status = await handle.getStatus();
    expect(status?.status).toBe(StatusString.ENQUEUED);
    expect(status?.applicationVersion).toBe(v2);

    // Shutdown and relaunch on v2
    await DBOS.shutdown();
    config = generateDBOSTestConfig();
    config.applicationVersion = v2;
    DBOS.setConfig(config);
    await DBOS.launch();

    // The workflow should now complete on v2
    const result = await handle.getResult();
    expect(result).toBe(42);

    const finalStatus = await handle.getStatus();
    expect(finalStatus?.status).toBe(StatusString.SUCCESS);
    expect(finalStatus?.applicationVersion).toBe(v2);
  });
});
