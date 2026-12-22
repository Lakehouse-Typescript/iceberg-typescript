import { catalogCommitConflictError } from '../../errors.js';
import type { TransactionFiles } from '../../../commit/transaction-files.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import {
  assertWritableConstraints,
} from '../../../metadata/schema/constraints.js';
import { writeBranchSnapshot } from '../../../metadata/snapshot/index.js';
import { mainBranch } from '../../../metadata/schema/values.js';
import { schemaFor } from '../../../metadata/index.js';
import type { SchemaInput, Snapshot, TableMetadata }
  from '../../../metadata/index.js';
import { assertSchemaFields } from '../../../metadata/schema/binding.js';
import { WriteControl } from '../../../write/control.js';
import type { DeleteOptions } from '../../../write/delete/index.js';
import { assertWritableMetadata, cleanupFiles } from '../../../write/index.js';
import type { PreparedChange } from '../../../write/index.js';
import type { RestDraftOptions } from './metadata.js';
import { stageSnapshot, type SnapshotChanges } from './stage-snapshot.js';

type PreparedOperation = SnapshotChanges &
  Pick<PreparedChange, 'created' | 'conflictScope'>;

export type PrepareDraftWrite = (
  io: WritableFileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  tableLocation: string,
) => Promise<PreparedOperation | undefined>;

export async function writeDraftSnapshot(
  files: TransactionFiles,
  base: TableMetadata,
  options: DeleteOptions,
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
  options: DeleteOptions & { expectedSchema?: SchemaInput },
): PrepareDraftWrite {
  const branch = options.branch ?? mainBranch;
  return async (io, refreshed, newParent) => {
    if (options.expectedSchema) {
      assertSchemaFields(options.expectedSchema, schemaFor(refreshed));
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
