import { catalogCommitConflictError } from '../../errors.js';
import type { TransactionFiles } from '../../../commit/transaction-files.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import {
  assertWritableConstraints,
} from '../../../metadata/schema/constraints.js';
import { writeBranchSnapshot } from '../../../metadata/snapshot/index.js';
import { mainBranch } from '../../../metadata/schema/values.js';
import type { Snapshot, TableMetadata } from '../../../metadata/index.js';
import { assertWriteRequirements, type WriteRequirements }
  from '../../../write/guards.js';
import { WriteControl } from '../../../write/control.js';
import type { DeleteOptions } from '../../../write/delete/index.js';
import { assertWritableMetadata, cleanupFiles } from '../../../write/index.js';
import type { PreparedChange } from '../../../write/index.js';
import { validateRowChangeRetry, type RowWritePlan }
  from '../../../write/rows/plan.js';
import type { RestDraftOptions } from './metadata.js';
import { prepareRowContent } from './row-write.js';
import { stageSnapshot, type SnapshotChanges } from './stage-snapshot.js';

type PreparedOperation = SnapshotChanges &
  Pick<PreparedChange, 'created' | 'conflictScope'> & {
    replacement?: RowWritePlan;
  };

export type PrepareDraftWrite = (
  io: WritableFileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  tableLocation: string,
) => Promise<PreparedOperation | undefined>;

export async function writeDraftSnapshot(
  files: TransactionFiles,
  base: TableMetadata,
  options: DeleteOptions & WriteRequirements,
  draftOptions: RestDraftOptions,
  prepare: PrepareDraftWrite,
  record: (
    branch: string,
    parent: Snapshot | undefined,
    receipt: Awaited<ReturnType<typeof stageSnapshot>>,
    planned: PreparedOperation,
  ) => void,
): Promise<void> {
  const control = new WriteControl(options);
  control.signal?.throwIfAborted();
  const io = control.fileIO(files.io);
  const branch = options.branch ?? mainBranch;
  assertWriteRequirements(base, branch, options, 'Transaction write');
  const parent = writeBranchSnapshot(base, branch);
  const guarded = draftOptions.metadataLocationGuard === true &&
    base['format-version'] === 4;
  if (!guarded) {
    assertWritableConstraints(base);
  }
  const write = {
    kms: options.encryption,
    encryption: assertWritableMetadata(base, options.encryption),
    constraintsChecked: !guarded,
  };
  const planned = await prepare(io, base, parent, base.location);
  if (!planned) {
    control.signal?.throwIfAborted();
    return;
  }
  let staged: string[] = [];
  try {
    const receipt = await stageSnapshot(io, base, parent, planned, write.kms, {
      files,
      engine: control.snapshotEngine,
      snapshotSummary: control.snapshotSummary,
      transformResolver: control.transformResolver,
      guarded,
      signal: control.signal,
      constraintFunctions:
        control.constraintFunctions ?? draftOptions.constraintFunctions,
      orc: control.orc,
      validatedWrite: write,
      onTiming: control.onTiming,
    });
    staged = receipt.staged;
    control.signal?.throwIfAborted();
    record(branch, parent, receipt, planned);
  } catch (error) {
    await cleanupFiles(io, [...planned.created, ...staged]);
    throw error;
  }
}

export function replayDraftWrite(
  initial: TableMetadata,
  latest: TableMetadata,
  base: TableMetadata,
  parent: Snapshot | undefined,
  planned: PreparedOperation,
  options: DeleteOptions,
): PrepareDraftWrite {
  const branch = options.branch ?? mainBranch;
  return async (io, refreshed, newParent) => {
    if (planned.replacement) {
      // Re-evaluate the target partitions against the new head using the
      // original data files. The input iterator has already been consumed.
      validateRowChangeRetry(base, refreshed);
      return prepareRowContent(
        io, refreshed, newParent, planned.replacement, options, planned.created,
        latest,
      );
    }
    const { prior: _prior, loaded: _loaded, ...change } = planned;
    const from = writeBranchSnapshot(initial, branch);
    const head = writeBranchSnapshot(latest, branch);
    if (
      (planned.rewrite &&
        parent?.['snapshot-id'] !== newParent?.['snapshot-id']) ||
      (planned.imported?.length &&
        from?.['snapshot-id'] !== head?.['snapshot-id'])
    ) {
      throw catalogCommitConflictError('The transaction snapshot changed');
    }
    const { rebaseRowChange } =
      await import('../../../write/rows/change-rebase.js');
    const { prior: _externalManifests, ...rebased } = await rebaseRowChange(
      io, base, refreshed, change, options, { from, head },
    );
    return rebased;
  };
}
