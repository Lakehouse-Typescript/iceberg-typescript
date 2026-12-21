import { IcebergError } from '../../errors.js';
import { randomBytes, randomUUID } from 'node:crypto';
import { unvalidatedConstraints } from '../../metadata/schema/constraints.js';
import type { ConstraintStatuses } from '../../metadata/schema/constraints.js';
import { sealFile, wrapSnapshotKey } from '../../encryption/index.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import type { FileIO, WritableFileIO } from '../../io/files/file-io.js';
import { writeMetadataArtifact } from '../../io/local/file-io.js';
import { colocatedDeletionFile, encodeManifestList }
  from '../../manifests/index.js';
import type { LoadedManifest, ManifestFile } from '../../manifests/index.js';
import {
  asLong,
  indexSchema,
  javaV4PreviewManifestLayout,
  schemaFor,
  v4ManifestLayoutProperty,
} from '../../metadata/index.js';
import type {
  LongLike,
  Schema,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { validateSnapshotOperation } from '../../metadata/snapshot/index.js';
import { nextMetadataTimestamp } from '../../metadata/schema/values.js';
import {
  validateLegacyWriteSchemas,
} from '../../metadata/schema/field-values.js';
import type { ManifestRewrite } from '../../maintenance/manifests/rewrite.js';
import type { PrewrittenManifest } from '../append/index.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import { preserveInlineManifestOrigins } from './manifests/inline-origins.js';
import {
  checkRowIdAllocation,
  finalizeManifestListEntries,
  prepareSnapshotManifests,
  type SnapshotManifestInput,
} from './prepare-manifest-list.js';
import { snapshotSummary } from './summary.js';
import { setSnapshotEncryption } from './encryption.js';
import { positionDeleteSummary } from '../delete/summary.js';
import { isStoredValueExpression }
  from '../../expressions/stored-expression.js';
import type { TransactionFiles } from '../../commit/transaction-files.js';
import type { SnapshotEngineSummary } from '../control.js';
import { childLocation } from '../../io/locations/data-location.js';
import type {
  ContentGroup, RowChangeValidation, SnapshotFileChanges, StagedChangeFiles,
} from '../types.js';

export interface SnapshotContent extends SnapshotFileChanges,
  Pick<StagedChangeFiles, 'stagedFile'>, RowChangeValidation {
  loaded?: ReadonlyMap<string, LoadedManifest> | undefined;
  prior?: ManifestFile[] | undefined;
  rewrite?: ManifestRewrite | undefined;
  imported?: readonly PrewrittenManifest[] | undefined;
  constraintStatuses?: ConstraintStatuses;
}

export interface SnapshotPreparationContext {
  io: FileIO;
  table: TableMetadata;
  parent: Snapshot | undefined;
  root: string;
  content: SnapshotContent;
  encryption: EncryptionWriter | undefined;
  files?: TransactionFiles | undefined;
  transformResolver?: TransformResolver | undefined;
}

interface PrepareSnapshotOptions extends SnapshotPreparationContext {
  engine?: SnapshotEngineSummary | undefined;
  snapshotSummary?: Readonly<Record<string, string>> | undefined;
}

interface PreparedSnapshot {
  snapshot: Snapshot;
  staged: { path: string; bytes: Uint8Array }[];
  snapshotRootLocation: string;
  manifests: ManifestFile[];
  dependencies?: string[];
  nextRowId: bigint | undefined;
  keyMetadata: Uint8Array | null;
}

let snapshotEntropy = Buffer.alloc(0);
let snapshotOffset = 0;

function newSnapshotId(metadata: TableMetadata): bigint {
  for (;;) {
    if (snapshotOffset === snapshotEntropy.length) {
      snapshotEntropy = randomBytes(128 * 8);
      snapshotOffset = 0;
    }
    const id =
      snapshotEntropy.readBigUInt64BE(snapshotOffset) & ((1n << 63n) - 1n);
    snapshotOffset += 8;
    if (
      id !== 0n &&
      !metadata.snapshots?.some((snapshot) => snapshot['snapshot-id'] === id)
    ) {
      return id;
    }
  }
}

function usesJavaPreviewManifestLayout(
  table: TableMetadata,
  schema: Schema,
  content: SnapshotContent,
  encryption: EncryptionWriter | undefined,
): boolean {
  const version = table['format-version'];
  const layout = table.properties?.[v4ManifestLayoutProperty];
  if (
    version === 4 &&
    layout !== undefined &&
    layout !== 'draft' &&
    layout !== javaV4PreviewManifestLayout
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Invalid ${v4ManifestLayoutProperty}`,
    );
  }
  const javaPreview = version === 4 && layout === javaV4PreviewManifestLayout;
  if (javaPreview) {
    if (
      table.snapshots?.some(
        (snapshot) => snapshot['root-manifest'] !== undefined,
      )
    ) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Java 1.12 preview tables cannot retain draft v4 root manifests',
      );
    }
    if (
      encryption ||
      table.constraints?.length ||
      table['stats-fields']?.length ||
      content.constraintStatuses !== undefined ||
      content.columnUpdates?.size
    ) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Java 1.12 preview writes require plaintext manifests and no ' +
          'constraints, stats-only fields, or column files',
      );
    }
    for (const historical of table.schemas ?? [schema]) {
      for (const field of indexSchema(historical).values()) {
        if (
          field.type === 'file' ||
          isStoredValueExpression(field['write-default'])
        ) {
          throw new IcebergError(
            'UNSUPPORTED_FEATURE',
            'Java 1.12 preview writes cannot represent file fields or ' +
              'write-default expressions',
          );
        }
      }
    }
  }
  return javaPreview;
}

export async function prepareSnapshotCommit(
  options: PrepareSnapshotOptions,
): Promise<PreparedSnapshot> {
  const { io, table, parent, content, encryption } = options;
  validateLegacyWriteSchemas(table);
  const version = table['format-version'];
  const schema = schemaFor(table);
  const schemaId = schema['schema-id'];
  const javaPreview = usesJavaPreviewManifestLayout(
    table, schema, content, encryption,
  );
  if (content.columnUpdates?.size && version !== 4) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Column-file updates require Iceberg format v4',
    );
  }
  if (version >= 3 && table['next-row-id'] !== undefined) {
    await checkRowIdAllocation(io, table, encryption?.kms);
  }
  const snapshotId = newSnapshotId(table);
  if (version === 2) {
    validateSnapshotOperation(
      content.summary.operation, snapshotId, 'INVALID_ARGUMENT',
    );
  }
  const parentId = parent?.['snapshot-id'];
  const sequence =
    version === 1
      ? 0n
      : asLong(
          (table['last-sequence-number'] ?? 0n) + 1n,
          'next sequence number',
        );
  const time = nextMetadataTimestamp(
    table['last-updated-ms'],
    version === 4 ? parent?.['timestamp-ms'] : undefined,
  );
  const details = { schemaId, snapshotId, parentId, sequence, time };
  return version === 4 && !javaPreview
    ? prepareRootManifestCommit(options, details)
    : prepareManifestListCommit(options, details);
}

interface NextSnapshot {
  schemaId: number;
  snapshotId: bigint;
  parentId: bigint | undefined;
  sequence: bigint;
  time: LongLike;
}

async function prepareRootManifestCommit(
  {
    io, table, parent, root, content, encryption, files, engine,
    snapshotSummary: customSummary,
    transformResolver,
  }: PrepareSnapshotOptions,
  { schemaId, snapshotId, parentId, sequence, time }: NextSnapshot,
): Promise<PreparedSnapshot> {
  const { groups, removed, summary, imported } = content;
  const { prepareV4SnapshotManifest } = await import('./root-manifest.js');
  const rootManifestLocation = childLocation(
    root,
    `snap-${snapshotId}-${randomUUID()}.parquet`,
  );
  const { staged, nextRowId, keyMetadata, dependencies, columnVectors } =
    await prepareV4SnapshotManifest({
      io,
      table,
      parent,
      root,
      path: rootManifestLocation,
      snapshotId,
      sequence,
      content,
      encryption,
      files,
      transformResolver,
    });
  const rootManifestBytes = staged.find(({ path }) =>
    path === rootManifestLocation)?.bytes;
  if (rootManifestBytes === undefined) {
    throw new IcebergError('INTERNAL_ERROR', 'Missing staged v4 root manifest');
  }
  const firstRowId = table['next-row-id'];
  if (firstRowId === undefined) {
    throw new IcebergError('INVALID_METADATA', 'Missing v4 next-row-id');
  }
  const statuses =
    content.constraintStatuses ?? unvalidatedConstraints(table);
  const summaryGroups: Pick<ContentGroup, 'files'>[] =
    imported ? [...groups, ...imported] : [...groups];
  const importedVectors = imported?.flatMap(({ files }) =>
    files.flatMap((file) => colocatedDeletionFile(file) ?? []),
  ) ?? [];
  const addedVectors = [...columnVectors.added, ...importedVectors];
  const removedFiles = [...removed, ...columnVectors.removed];
  const vectorSummary = addedVectors.length || columnVectors.removed.length
    ? positionDeleteSummary(addedVectors, columnVectors.removed)
    : {};
  if (addedVectors.length) {
    summaryGroups.push({ files: addedVectors });
  }
  if (importedVectors.length) {
    vectorSummary['added-files-size'] = String(
      BigInt(summary['added-files-size'] ?? '0') +
      BigInt(vectorSummary['added-files-size'] ?? '0'),
    );
  }
  const snapshot: Snapshot = {
    'snapshot-id': snapshotId,
    'timestamp-ms': time,
    'sequence-number': sequence,
    'root-manifest': rootManifestLocation,
    'root-size-in-bytes': BigInt(rootManifestBytes.byteLength),
    'schema-id': schemaId,
    'first-row-id': firstRowId,
    'added-rows': nextRowId - firstRowId,
    ...(parentId !== undefined && { 'parent-snapshot-id': parentId }),
    ...(statuses && { 'constraint-statuses': statuses }),
    summary: snapshotSummary(
      parent,
      {
        ...customSummary,
        ...summary,
        ...vectorSummary,
        ...engine,
      },
      summaryGroups,
      removedFiles,
    ),
  };
  if (content.stagedFile) {
    staged.unshift(content.stagedFile);
  }
  return {
    snapshot,
    staged,
    snapshotRootLocation: rootManifestLocation,
    manifests: [],
    dependencies,
    nextRowId,
    keyMetadata,
  };
}

function registerImportedDependencies(
  files: TransactionFiles | undefined,
  imported: readonly PrewrittenManifest[] | undefined,
): void {
  if (files && imported) {
    for (const {
      manifest, files: additions, fileAliases, copy, rewrite,
    } of imported) {
      for (const [path, resolved] of fileAliases) {
        files.addAlias(path, resolved);
      }
      if (!copy && !rewrite) {
        files.addDependencies(
          manifest.path,
          additions.map((file) => file.path),
        );
      }
    }
  }
}

async function prepareManifestListCommit(
  {
    io, table, parent, root, content, encryption, files, engine,
    snapshotSummary: customSummary,
    transformResolver,
  }: PrepareSnapshotOptions,
  { schemaId, snapshotId, parentId, sequence, time }: NextSnapshot,
): Promise<PreparedSnapshot> {
  const { groups, removed, summary, loaded, rewrite, imported } = content;
  const version = table['format-version'];
  let change: SnapshotManifestInput['change'];
  if (rewrite) {
    change = { kind: 'rewrite', rewrite };
  } else {
    const fileChanges = {
      groups,
      removed,
      prior: content.prior ??
        (parent
          ? await loadSnapshotManifests(io, parent, table, encryption?.kms)
          : []),
      ...(content.packRewrittenManifests && {
        packRewrittenManifests: content.packRewrittenManifests,
      }),
    };
    change = imported?.length
      ? { ...fileChanges, kind: 'import', imported }
      : { ...fileChanges, kind: 'files' };
  }
  const manifestListLocation = childLocation(
    root,
    `snap-${snapshotId}-${randomUUID()}.avro`,
  );
  const {
    manifests: pendingManifests,
    staged,
    summary: manifestSummary,
  } = await prepareSnapshotManifests({
    io,
    table,
    root,
    snapshotId,
    sequence,
    encryption,
    loaded,
    change,
    transformResolver: version >= 3 ? transformResolver : undefined,
    onManifest: files
      ? (path, entries) =>
          files.addDependencies(
            path,
            entries.map((entry) => entry.file.path),
          )
      : undefined,
  });
  registerImportedDependencies(files, imported);
  const firstRowId = table['next-row-id'];
  const { manifests, nextRowId } = await finalizeManifestListEntries(
    io,
    table,
    snapshotId,
    await preserveInlineManifestOrigins(
      io, table, parent, pendingManifests, encryption?.kms,
    ),
    encryption?.kms,
  );
  const snapshot: Snapshot = {
    'snapshot-id': snapshotId,
    'timestamp-ms': time,
    'manifest-list': manifestListLocation,
    'schema-id': schemaId,
    summary: snapshotSummary(
      parent,
      {
        ...customSummary,
        ...summary,
        ...manifestSummary,
        ...engine,
        ...(rewrite && { 'manifests-created': String(staged.length) }),
      },
      imported ? [...groups, ...imported] : groups,
      removed,
    ),
  };
  if (parentId !== undefined) {
    snapshot['parent-snapshot-id'] = parentId;
  }
  if (version >= 2) {
    snapshot['sequence-number'] = sequence;
  }
  if (firstRowId !== undefined && nextRowId !== undefined) {
    snapshot['first-row-id'] = firstRowId;
    snapshot['added-rows'] = nextRowId - firstRowId;
  }
  const list = sealFile(
    encodeManifestList(
      version,
      snapshotId,
      parentId,
      sequence,
      manifests,
      firstRowId,
    ),
    encryption,
  );
  staged.push({ path: manifestListLocation, bytes: list.bytes });
  if (content.stagedFile) {
    staged.unshift(content.stagedFile);
  }
  return {
    snapshot,
    staged,
    snapshotRootLocation: manifestListLocation,
    manifests,
    nextRowId,
    keyMetadata: list.keyMetadata,
  };
}

export async function assignSnapshotKey(
  table: TableMetadata,
  snapshot: Snapshot,
  keyMetadata: Uint8Array | null,
  encryption: EncryptionWriter | undefined,
) {
  if (!encryption || !keyMetadata) {
    return;
  }
  const keys = await wrapSnapshotKey(table, keyMetadata, encryption);
  setSnapshotEncryption(snapshot, keys);
  return keys;
}

/**
 * Records ownership only after each exclusive write succeeds, and waits for
 * every sibling before returning a failure.
 */
export async function persistSnapshotFiles(
  io: WritableFileIO,
  {
    staged,
    snapshotRootLocation,
    manifests,
    dependencies,
  }: Pick<
    PreparedSnapshot,
    'staged' | 'snapshotRootLocation' | 'manifests' | 'dependencies'
  >,
  written: string[],
  {
    files,
    prerequisite,
    concurrency = 1,
  }: {
    files?: TransactionFiles | undefined;
    prerequisite?: (() => Promise<void>) | undefined;
    concurrency?: number;
  } = {},
): Promise<void> {
  const operations = staged.map(({ path, bytes }) => async () => {
    await writeMetadataArtifact(io, path, bytes);
    written.push(path);
  });
  if (prerequisite) {
    operations.unshift(prerequisite);
  }
  for (let offset = 0; offset < operations.length; offset += concurrency) {
    const results = await Promise.allSettled(
      operations.slice(offset, offset + concurrency).map((write) => write()),
    );
    const failed = results.find((result) => result.status === 'rejected');
    if (failed) {
      throw failed.reason;
    }
  }
  files?.addDependencies(
    snapshotRootLocation,
    dependencies ?? manifests.map((manifest) => manifest.path),
  );
}
