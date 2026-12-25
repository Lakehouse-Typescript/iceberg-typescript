import type { LocalImports } from '../../table/local/imports.js';
import { ManifestContent } from '../../manifests/wire.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import { checkFileAttachments } from '../../io/checks/file-attachments.js';
import { v4VectorDataLocations } from '../../manifests/v4/types.js';
import type { TableMetadata, Snapshot, Primitive }
  from '../../metadata/index.js';
import type { ContentGroup } from '../index.js';
import type { ManifestEntry, ManifestFile } from '../../manifests/index.js';
import { assertExternalDataFilesAllowed } from '../../orc/table-encryption.js';
import { integer, asLong } from '../../metadata/index.js';
import { IcebergError } from '../../errors.js';
import {
  decodeInternalAvro,
  updateAvroHeaderMetadata,
} from '../../avro/container/index.js';
import type { AvroContainer } from '../../avro/container/index.js';
import { encodeManifestEntries, EntryStatus, manifestEntries }
  from '../../manifests/index.js';
import {
  avroFieldReader,
  avroRecordFieldIndex,
} from '../../avro/records/schema.js';
import { manifestPartitionSummaries } from '../../metrics/summary.js';
import { ambiguousUuidBounds } from '../../values/conversion.js';
import type {
  AppendFilesOptions,
  PrewrittenManifest,
  ResolvedDataFile,
} from './types.js';
import { resolveFileLocation, dataFileLocation } from './locations.js';
import {
  manifestAppendLayouts,
  type ManifestAppendLayout,
} from './manifest-layout.js';
import { prepareFileAppend } from './file-import.js';
import { parquetMagic } from '../../parquet/format.js';
import {
  keepVerifiedNativeStatistics, readPrewrittenNativeManifest,
  samePruningMetrics,
} from './native-manifest-import.js';

export { collectManifestPaths } from './descriptors.js';

export async function prepareManifestAppend(
  io: FileIO,
  table: TableMetadata,
  parent: Snapshot | undefined,
  paths: readonly string[],
  options: AppendFilesOptions,
  imports?: LocalImports,
): Promise<{
  groups: ContentGroup[];
  prior: ManifestFile[];
  imported: PrewrittenManifest[];
  summary: Record<string, string>;
}> {
  if (paths.length) {
    assertExternalDataFilesAllowed(table);
  }
  const manifests = new Set<string>();
  const imported: PrewrittenManifest[] = [];
  const files: ResolvedDataFile[] = [];
  const storedPartitionTypes = new Map<
    ResolvedDataFile,
    ReadonlyMap<string, Primitive>
  >();
  const layouts = manifestAppendLayouts(table, options);
  const lastSequence = table['last-sequence-number'] ?? 0n;
  const source = withReadSignal(io, options.signal);
  for (const input of paths) {
    options.signal?.throwIfAborted();
    const { path, key } = await resolveFileLocation(
      io,
      dataFileLocation(input),
    );
    if (manifests.has(key)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Duplicate appended manifest ${path}`,
      );
    }
    manifests.add(key);
    await imports?.capture(path);
    const bytes = await io.read(path, options.signal);
    if (Buffer.from(bytes.subarray(0, 4)).toString('ascii') === parquetMagic) {
      const item = await readPrewrittenNativeManifest(
        table, path, bytes, layouts, files, storedPartitionTypes,
      );
      for (const file of item.files) {
        options.signal?.throwIfAborted();
        await checkFileAttachments(source, file, {
          encryption: options.encryption,
          expectedVectorTarget: v4VectorDataLocations.get(file) ?? file.path,
        });
      }
      imported.push(item);
      continue;
    }
    const container = decodeInternalAvro(bytes);
    const layout = layouts.read(path, container);
    const { specId, types } = layout;
    const item = readPrewrittenManifest(
      path, bytes, container, layout, lastSequence, table['format-version'],
    );
    for (const file of item.files) {
      const resolved = { ...file, specId };
      files.push(resolved);
      storedPartitionTypes.set(resolved, types);
    }
    imported.push(item);
  }

  const prepared = await prepareFileAppend(io, table, parent, files, options, {
    layouts: { files: storedPartitionTypes, retired: layouts.retiredTypes },
    imports,
  });
  let offset = 0;
  for (const item of imported) {
    const resolved = prepared.additions.slice(
      offset,
      offset + item.files.length,
    );
    item.fileAliases = resolved.flatMap((file, index): [string, string][] => {
      const path = item.files[index]?.path;
      return path !== undefined && path !== file.path
        ? [[path, file.path]]
        : [];
    });
    offset += item.files.length;
    if (options.trustFileMetadata !== true) {
      keepVerifiedNativeStatistics(item, resolved);
      if (item.legacyLayout && resolved.some((file, index) => {
        const original = item.files[index];
        return original !== undefined && !samePruningMetrics(original, file);
      })) {
        item.rewrite = item.legacyLayout;
      }
    }
    item.files = resolved;
  }
  for (const manifest of prepared.prior) {
    const { key } = await resolveFileLocation(
      io,
      dataFileLocation(manifest.path),
    );
    if (manifests.has(key)) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Manifest ${manifest.path} is already live in the target snapshot`,
      );
    }
  }
  return {
    groups: [],
    prior: prepared.prior,
    imported,
    summary: prepared.summary,
  };
}

function readPrewrittenManifest(
  path: string,
  bytes: Uint8Array,
  container: AvroContainer,
  layout: ManifestAppendLayout,
  lastSequence: bigint,
  tableVersion: TableMetadata['format-version'],
): PrewrittenManifest {
  const { version, spec, specId, types, stored } = layout;
  let minimumDataSequence: bigint | undefined;
  const dataSequences: (bigint | null)[] = [];
  function* unassignedRecords() {
    let fields: ReturnType<typeof avroRecordFieldIndex> | undefined;
    for (const record of container.records) {
      const get = avroFieldReader(
        record,
        (fields ??= avroRecordFieldIndex(container.schema)),
      );
      const snapshot = get(1);
      const unassigned =
        snapshot == null || (version === 1 && snapshot === -1n);
      if (get(0) !== EntryStatus.Added || !unassigned || get(4) != null) {
        throw new IcebergError(
          'INVALID_METADATA',
          `Prewritten manifest ${path
            } must contain only unassigned added entries`,
        );
      }
      const explicit = get(3);
      let dataSequence: bigint | null = null;
      if (explicit != null) {
        const sequence = asLong(explicit, 'prewritten data sequence number');
        if (version === 1 || sequence < 0n || sequence > lastSequence) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Prewritten manifest ${path
              } has a data sequence number outside the table history`,
          );
        }
        if (
          minimumDataSequence === undefined ||
          sequence < minimumDataSequence
        ) {
          minimumDataSequence = sequence;
        }
        dataSequence = sequence;
      }
      dataSequences.push(dataSequence);
      yield record;
    }
  }
  const manifest: ManifestFile = {
    path,
    length: BigInt(bytes.length),
    partitionSpecId: specId,
    content: ManifestContent.Data,
    sequenceNumber: 0n,
    minSequenceNumber: 0n,
    snapshotId: 0n,
    addedFilesCount: 0,
    existingFilesCount: 0,
    deletedFilesCount: 0,
    addedRowsCount: 0n,
    existingRowsCount: 0n,
    deletedRowsCount: 0n,
    partitions: null,
    keyMetadata: null,
    firstRowId: null,
  };
  const entries = [
    ...manifestEntries(
      { ...container, records: unassignedRecords() },
      version >= 2
        ? { ...manifest, sequenceNumber: lastSequence + 1n }
        : manifest,
      spec,
    ),
  ];
  const manifestFiles = entries.map(({ file }) => file);
  if (
    !manifestFiles.length ||
    manifestFiles.some((file) => file.firstRowId != null)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Prewritten manifest ${path
        } must contain files with unassigned row lineage`,
    );
  }
  manifest.addedFilesCount = integer(
    manifestFiles.length, 'manifest added files',
  );
  manifest.addedRowsCount = asLong(
    manifestFiles.reduce((sum, file) => sum + file.recordCount, 0n),
    'manifest added rows',
  );
  manifest.partitions = manifestPartitionSummaries(
    tableVersion, types, manifestFiles,
  );
  const copy = prewrittenManifestCopy(
    bytes, container, layout, tableVersion, entries, dataSequences,
  );
  return {
    manifest,
    files: manifestFiles,
    fileAliases: [],
    ...(minimumDataSequence !== undefined && { minimumDataSequence }),
    ...(copy && { copy }),
    ...(version === 1 && { rewrite: { schema: stored.schema, types } }),
    ...(tableVersion === 4 && version !== 1 && {
      legacyLayout: { schema: stored.schema, types }, dataSequences,
    }),
  };
}

function prewrittenManifestCopy(
  bytes: Uint8Array,
  container: AvroContainer,
  { version, spec, types, stored }: ManifestAppendLayout,
  tableVersion: TableMetadata['format-version'],
  entries: ManifestEntry[],
  dataSequences: readonly (bigint | null)[],
): PrewrittenManifest['copy'] {
  const { schema } = stored;
  const sanitize = (version === 2 || version === 3) && tableVersion <= 3 &&
    [...stored.fields.values()].some(({ id, type }) => type === 'uuid' &&
      entries.some(({ file }) => ambiguousUuidBounds(
        file.lowerBounds?.get(id), file.upperBounds?.get(id),
      )));
  if (sanitize) {
    const unassigned = entries.map((entry, index) => ({
      ...entry,
      snapshotId: null,
      dataSequenceNumber: dataSequences[index] ?? null,
      fileSequenceNumber: null,
    }));
    return {
      bytes: encodeManifestEntries(
        { version, schema, spec, content: ManifestContent.Data },
        unassigned,
        types,
      ),
    };
  }
  if (version !== 1 && container.metadata['schema-id'] === undefined) {
    return {
      bytes: updateAvroHeaderMetadata(bytes, {
        'schema-id': Buffer.from(String(schema['schema-id'])),
      }),
    };
  }
}
