import { IcebergError } from '../../errors.js';
import { isDeepStrictEqual } from 'node:util';
import {
  boundMetrics, countMetrics, ManifestContent, TrackedContent, trackingStatus,
} from '../../manifests/wire.js';
import { decodeV4Manifest } from '../../manifests/v4/codec.js';
import type { ContentFileDescriptor, DataFile } from '../../manifests/index.js';
import { v4DataFile, v4DataSpec } from '../../manifests/v4/data-files.js';
import { asLong, usesV4RootManifests } from '../../metadata/index.js';
import type { Primitive, TableMetadata } from '../../metadata/index.js';
import type {
  PrewrittenManifest, PrewrittenNativeManifest, ResolvedDataFile,
} from './types.js';
import type { manifestAppendLayouts } from './manifest-layout.js';

const pruningMetrics = [...countMetrics, ...boundMetrics];

export function samePruningMetrics(
  original: ContentFileDescriptor,
  measured: ContentFileDescriptor,
  fieldId?: number,
): boolean {
  return pruningMetrics.every((metric) => {
    const before = original[metric];
    const after = measured[metric];
    return fieldId === undefined
      ? isDeepStrictEqual(before ?? null, after ?? null)
      : isDeepStrictEqual(before?.get(fieldId), after?.get(fieldId));
  });
}

export function keepVerifiedNativeStatistics(
  { native, files }: PrewrittenManifest,
  verified: readonly ContentFileDescriptor[],
): void {
  if (!native) {
    return;
  }
  for (const [index, entry] of native.entries.entries()) {
    const original = files[index];
    const measured = verified[index];
    const stats = entry.file.contentStats;
    if (!original || !measured || !stats) {
      continue;
    }
    const retained = new Map([...stats].filter(([id]) =>
      samePruningMetrics(original, measured, id),
    ));
    if (retained.size !== stats.size) {
      entry.file = { ...entry.file, contentStats: retained };
    }
  }
}

export async function readPrewrittenNativeManifest(
  table: TableMetadata,
  path: string,
  bytes: Uint8Array,
  layouts: ReturnType<typeof manifestAppendLayouts>,
  resolved: ResolvedDataFile[],
  storedPartitionTypes: Map<ResolvedDataFile, ReadonlyMap<string, Primitive>>,
): Promise<PrewrittenManifest> {
  if (!usesV4RootManifests(table)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Prewritten Parquet manifests require native Iceberg v4',
    );
  }
  const { files, ...layout } = await decodeV4Manifest(bytes);
  if (!files.length) {
    throw new IcebergError(
      'INVALID_METADATA', `Prewritten manifest ${path} is empty`,
    );
  }
  const lastSequence = table['last-sequence-number'] ?? 0n;
  const entries: PrewrittenNativeManifest['entries'] = [];
  const additions: DataFile[] = [];
  const typesBySpec = new Map<number, Map<string, Primitive>>();
  let addedRowsCount = 0n;
  for (const file of files) {
    const tracking = file.tracking;
    if (
      file.contentType !== TrackedContent.Data ||
      tracking.status !== trackingStatus.Added ||
      tracking.snapshotId !== undefined ||
      tracking.fileSequenceNumber !== undefined ||
      tracking.firstRowId !== undefined ||
      tracking.modifiedSnapshotId !== undefined
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Prewritten manifest ${path} must contain only unassigned data files`,
      );
    }
    if ((tracking.dataSequenceNumber ?? 0n) > lastSequence) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Prewritten manifest ${path} has a data sequence number outside ` +
          'the table history',
      );
    }
    const spec = v4DataSpec(table, file);
    const specId = spec['spec-id'];
    let types = typesBySpec.get(specId);
    if (!types) {
      types = layouts.readNative(
        path, layout.schemaId, spec, layout.partitionFields,
      );
      typesBySpec.set(specId, types);
    }
    const data = Object.assign(
      v4DataFile(table, file, spec, undefined, layout.schemaId, undefined),
      { specId },
    );
    resolved.push(data);
    additions.push(data);
    storedPartitionTypes.set(data, types);
    entries.push({ file, specId });
    addedRowsCount = asLong(addedRowsCount + file.recordCount, 'added rows');
  }
  return {
    manifest: {
      path,
      length: BigInt(bytes.length),
      partitionSpecId: entries[0]?.specId ?? 0,
      content: ManifestContent.Data,
      sequenceNumber: 0n,
      minSequenceNumber: 0n,
      snapshotId: 0n,
      addedFilesCount: files.length,
      existingFilesCount: 0,
      deletedFilesCount: 0,
      addedRowsCount,
      existingRowsCount: 0n,
      deletedRowsCount: 0n,
      partitions: null,
      keyMetadata: null,
      firstRowId: null,
    },
    files: additions,
    fileAliases: [],
    native: { ...layout, entries },
  };
}
