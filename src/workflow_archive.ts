// Workflow archiving (Transact Enterprise): completed workflows are copied out of the
// system database, and retention only deletes those already copied.

import * as enterprise from './enterprise';
import { DBOSError, DBOSWorkflowArchiveNotConfiguredError } from './error';
import type { SystemDatabase } from './system_database';
import type { PoolClient } from 'pg';

/**
 * Where completed workflows are archived, such as the enterprise package's Parquet archive.
 * Its `archiveID` names the location, so it must not change once workflows are in it.
 */
export interface WorkflowArchive {
  readonly archiveID: string;
}

/** Read the archived snapshot (workflowID, completedAt), returning its copy into `sysdb` on the given client's transaction or its own. */
export async function readArchivedWorkflow(
  sysdb: SystemDatabase,
  archive: WorkflowArchive | undefined,
  workflowID: string,
  completedAt: number,
): Promise<(client: PoolClient | undefined) => Promise<void>> {
  if (archive === undefined) {
    throw new DBOSWorkflowArchiveNotConfiguredError();
  }
  return await enterprise
    .load(enterprise.WORKFLOW_ARCHIVE.description)
    .readArchivedWorkflow(sysdb, archive, workflowID, completedAt);
}

/** Copy the archived snapshot (workflowID, completedAt) back into `sysdb`. */
export async function importArchivedWorkflow(
  sysdb: SystemDatabase,
  archive: WorkflowArchive | undefined,
  workflowID: string,
  completedAt: number,
): Promise<void> {
  await (
    await readArchivedWorkflow(sysdb, archive, workflowID, completedAt)
  )(undefined);
}

export const ARCHIVE_SHARDED_REFUSED = 'Workflow archiving is not supported on a sharded system database';

/** Refuse a workflow archive on a system database its archiver cannot run on. */
export async function checkArchiveSupported(sysdb: SystemDatabase): Promise<void> {
  if (sysdb.sharded) {
    throw new DBOSError(ARCHIVE_SHARDED_REFUSED);
  }
  // Without advisory locks there, every process would archive every workflow.
  if (await sysdb.isCockroach()) {
    throw new DBOSError('Workflow archiving is not supported on CockroachDB');
  }
}
