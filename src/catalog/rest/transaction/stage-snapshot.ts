import { ENCRYPTION_KEY_ID, METADATA_PATH } from '../../../table/properties.js';
import {
  assertWritableConstraints, constraintStatuses, type ConstraintStatuses,
} from '../../../metadata/schema/constraints.js';
import {
  validateLocalConstraints,
} from '../../../write/constraint-validation.js';
import type {
  ConstraintFunctionResolver,
} from '../../../write/constraint-validation.js';
import { resolveWriteRoot } from '../../../io/locations/data-location.js';
import type {
  EncryptionWriteOptions,
  EncryptionWriter,
  SnapshotKeyUpdates,
} from '../../../encryption/index.js';
import {
  withReadSignal,
  type WritableFileIO,
} from '../../../io/files/file-io.js';
import type { EncryptedKey, Snapshot, TableMetadata }
  from '../../../metadata/index.js';
import type { OrcKeyOptions } from '../../../orc/read/encryption.js';
import type { RestTableResponse } from '../types.js';
import type { EncryptionUpdate, SnapshotUpdate } from '../commit-types.js';
import type {
  TransformResolver,
} from '../../../partition/runtime-transform.js';
import { wireSnapshot } from '../../../metadata/schema/schema-json.js';
import {
  assignSnapshotKey,
  persistSnapshotFiles,
  prepareSnapshotCommit,
} from '../../../write/snapshot/prepare.js';
import type { SnapshotContent } from '../../../write/snapshot/prepare.js';
import { snapshotRef } from '../../../table/snapshot-refs.js';
import type { TransactionFiles } from '../../../commit/transaction-files.js';
import type {
  SnapshotEngineSummary, WriteTimingReporter,
} from '../../../write/control.js';
import { measureWriteTiming } from '../../../write/timing.js';
import { assertWritableMetadata, cleanupFiles } from '../../../write/index.js';

function sameConstraintStatuses(
  actual: ConstraintStatuses | undefined,
  expected: ConstraintStatuses | undefined,
): boolean {
  return constraintStatuses.every((status) => {
    const left = actual?.[status] ?? [];
    const right = expected?.[status] ?? [];
    return (
      left.length === right.length && left.every((id) => right.includes(id))
    );
  });
}

export function hasSnapshot(
  table: RestTableResponse,
  uuid: string,
  candidate: Snapshot,
  keys?: SnapshotKeyUpdates,
  verifyConstraintStatuses = false,
): boolean {
  const metadata = table.metadata;
  if (
    metadata['table-uuid'] !== uuid ||
    !metadata.snapshots?.some(
      (snapshot) =>
        snapshot['snapshot-id'] === candidate['snapshot-id'] &&
        snapshot['manifest-list'] === candidate['manifest-list'] &&
        snapshot['root-manifest'] === candidate['root-manifest'] &&
        snapshot['root-size-in-bytes'] ===
          candidate['root-size-in-bytes'] &&
        (!verifyConstraintStatuses ||
          sameConstraintStatuses(
            snapshot['constraint-statuses'],
            candidate['constraint-statuses'],
          )) &&
        snapshot['key-id'] === candidate['key-id'] &&
        snapshot['encrypted-key-metadata'] ===
          candidate['encrypted-key-metadata'] &&
        snapshot['encrypted-by-id'] === candidate['encrypted-by-id'],
    )
  ) {
    return false;
  }
  if (!keys) {
    return true;
  }
  if (
    metadata.properties?.[ENCRYPTION_KEY_ID] !==
    keys.wrappingKey['encrypted-by-id']
  ) {
    return false;
  }
  const records = metadata['encryption-keys'];
  if (!Array.isArray(records)) {
    return false;
  }
  const committed = new Map<string, EncryptedKey>();
  for (const record of records) {
    if (
      typeof record?.['key-id'] !== 'string' ||
      committed.has(record['key-id'])
    ) {
      return false;
    }
    committed.set(record['key-id'], record);
  }
  return [...keys.added, keys.wrappingKey].every((key) => {
    const stored = committed.get(key['key-id']);
    return (
      stored?.['encrypted-key-metadata'] === key['encrypted-key-metadata'] &&
      stored['encrypted-by-id'] === key['encrypted-by-id'] &&
      stored.properties?.KEY_TIMESTAMP === key.properties?.KEY_TIMESTAMP
    );
  });
}

export interface SnapshotChanges extends SnapshotContent {
  stageOnly?: boolean;
}

export interface SnapshotWriteContext {
  kms: EncryptionWriteOptions | undefined;
  encryption: EncryptionWriter | undefined;
  constraintsChecked: boolean;
}

export function metadataArtifactRoot(
  table: Pick<TableMetadata, 'location' | 'properties'>,
): string {
  return resolveWriteRoot(
    table.location,
    table.properties?.[METADATA_PATH] ?? 'metadata',
  );
}

export async function stageSnapshot(
  io: WritableFileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  changes: SnapshotChanges,
  kms?: EncryptionWriteOptions,
  {
    files,
    engine,
    snapshotSummary,
    transformResolver,
    guarded = false,
    signal,
    constraintFunctions,
    orc,
    validatedWrite,
    onTiming,
  }: {
    files?: TransactionFiles;
    engine?: SnapshotEngineSummary | undefined;
    snapshotSummary?: Readonly<Record<string, string>> | undefined;
    transformResolver?: TransformResolver | undefined;
    guarded?: boolean;
    signal?: AbortSignal | undefined;
    constraintFunctions?: ConstraintFunctionResolver | undefined;
    orc?: OrcKeyOptions | undefined;
    validatedWrite?: SnapshotWriteContext;
    onTiming?: WriteTimingReporter | undefined;
  } = {},
): Promise<{
  snapshot: Snapshot;
  staged: string[];
  keys: SnapshotKeyUpdates | undefined;
}> {
  if (!guarded && !validatedWrite?.constraintsChecked) {
    assertWritableConstraints(table);
  }
  const encryption = validatedWrite
    ? validatedWrite.encryption
    : assertWritableMetadata(table, kms);
  const root = metadataArtifactRoot(table);
  const prepared = await measureWriteTiming(
    onTiming, 'manifest-prepare', () => prepareSnapshotCommit({
      io: withReadSignal(io, signal),
      table,
      parent,
      root,
      content: changes,
      encryption,
      files,
      engine,
      snapshotSummary,
      transformResolver,
    }),
  );
  const { snapshot, keyMetadata } = prepared;
  const keys = await assignSnapshotKey(
    table,
    snapshot,
    keyMetadata,
    encryption,
  );
  const staged: string[] = [];
  try {
    await measureWriteTiming(onTiming, 'manifest-write', () =>
      persistSnapshotFiles(io, prepared, staged, { files }));
    const checkEnforced =
      changes.constraintStatuses === undefined &&
      guarded &&
      table.constraints?.some((constraint) => constraint.enforced);
    if (checkEnforced || changes.verifyRewriteRows) {
      const candidate: TableMetadata = {
        ...table,
        snapshots: [...(table.snapshots ?? []), snapshot],
        ...(snapshot['sequence-number'] !== undefined && {
          'last-sequence-number': snapshot['sequence-number'],
        }),
        ...(prepared.nextRowId !== undefined && {
          'next-row-id': prepared.nextRowId,
        }),
        ...(keys && {
          'encryption-keys': [
            ...(table['encryption-keys'] ?? []),
            ...keys.added,
          ],
        }),
      };
      if (changes.verifyRewriteRows) {
        const { validateRewriteRows } =
          await import('../../../write/file-delta/lineage.js');
        await validateRewriteRows(
          io, table, candidate, parent, snapshot, changes, kms, signal, orc,
        );
      }
      if (checkEnforced) {
        snapshot['constraint-statuses'] = await validateLocalConstraints(
          io, candidate, snapshot, parent, changes, kms, signal,
          constraintFunctions, orc,
        );
      }
    }
    return { snapshot, staged, keys };
  } catch (error) {
    await cleanupFiles(io, staged);
    throw error;
  }
}

export function snapshotUpdates(
  table: TableMetadata,
  branch: string,
  { snapshot, keys }: Awaited<ReturnType<typeof stageSnapshot>>,
  stageOnly?: boolean,
): (EncryptionUpdate | SnapshotUpdate)[] {
  const updates: (EncryptionUpdate | SnapshotUpdate)[] = [
    ...(keys?.added ?? []).map<EncryptionUpdate>((key) => ({
      action: 'add-encryption-key',
      'encryption-key': key,
    })),
    {
      action: 'add-snapshot',
      snapshot: wireSnapshot(snapshot, table.location),
    },
  ];
  if (!stageOnly) {
    updates.push({
      ...snapshotRef(table, branch),
      action: 'set-snapshot-ref',
      'ref-name': branch,
      type: 'branch',
      'snapshot-id': snapshot['snapshot-id'],
    });
  }
  return updates;
}
