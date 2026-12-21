import { ManifestContent } from '../../../manifests/wire.js';
import { randomUUID } from 'node:crypto';
import type { PrewrittenManifest } from '../../append/index.js';
import { avroWriteCompression } from '../../../avro/container/block-codecs.js';
import type { AvroCompression } from '../../../avro/container/block-codecs.js';
import { partitionPath } from '../../../io/locations/data-location.js';
import { checkUnassignedFileLineage }
  from '../../../io/checks/data-file-lineage.js';
import { sealFile, type EncryptionWriter } from '../../../encryption/index.js';
import {
  decodeAvroManifest,
  encodeManifestEntries,
  EntryStatus,
  FileContent,
  loadManifest,
  partitionTypes,
  validateRuntimePartitionLayout,
} from '../../../manifests/index.js';
import type {
  ContentFileDescriptor,
  HistoricalPartitionLayout,
  LoadedManifest,
  ManifestEntry,
  ManifestFile,
} from '../../../manifests/index.js';
import { propertyInt, partitionSpecsById, requirePartitionSpec }
  from '../../../metadata/index.js';
import type {
  FormatVersion,
  PartitionSpec,
  Schema,
} from '../../../metadata/index.js';
import { manifestPartitionSummaries } from '../../../metrics/summary.js';
import type { TransformResolver }
  from '../../../partition/runtime-transform.js';
import type { SnapshotManifestInput } from '../prepare-manifest-list.js';
import { LegacyFileSequences } from './legacy-file-sequences.js';
import { partitionKey } from '../../../values/index.js';
import { childLocation, schemaForPartitionSpec } from '../../index.js';

const emptyPartitionMetrics = {
  'added-data-files': 0n,
  'deleted-data-files': 0n,
  'added-equality-delete-files': 0n,
  'removed-equality-delete-files': 0n,
  'added-position-delete-files': 0n,
  'removed-position-delete-files': 0n,
  'added-delete-files': 0n,
  'removed-delete-files': 0n,
  'added-dvs': 0n,
  'removed-dvs': 0n,
  'added-records': 0n,
  'deleted-records': 0n,
  'added-files-size': 0n,
  'removed-files-size': 0n,
  'added-position-deletes': 0n,
  'removed-position-deletes': 0n,
  'added-equality-deletes': 0n,
  'removed-equality-deletes': 0n,
};
type PartitionMetrics = typeof emptyPartitionMetrics;

function updatePartitionMetrics(
  metrics: PartitionMetrics,
  file: ContentFileDescriptor,
  added: boolean,
): void {
  const increment = (key: keyof PartitionMetrics, amount = 1n): void => {
    metrics[key] += amount;
  };
  increment(
    added ? 'added-files-size' : 'removed-files-size',
    file.contentSize ?? file.fileSize,
  );
  if (file.content === FileContent.Data) {
    increment(added ? 'added-data-files' : 'deleted-data-files');
    increment(added ? 'added-records' : 'deleted-records', file.recordCount);
    return;
  }
  increment(added ? 'added-delete-files' : 'removed-delete-files');
  if (file.content === FileContent.EqualityDeletes) {
    increment(
      added ? 'added-equality-delete-files' : 'removed-equality-delete-files',
    );
    increment(
      added ? 'added-equality-deletes' : 'removed-equality-deletes',
      file.recordCount,
    );
  } else {
    if (file.format === 'PUFFIN') {
      increment(added ? 'added-dvs' : 'removed-dvs');
    } else {
      increment(
        added ? 'added-position-delete-files' : 'removed-position-delete-files',
      );
    }
    increment(
      added ? 'added-position-deletes' : 'removed-position-deletes',
      file.recordCount,
    );
  }
}

type PreviewManifestWriter = (
  typeof import('../../../manifests/compat/java-preview.js')
)['encodeJavaPreviewParquetManifest'];

export class ManifestStager {
  private readonly pending = new Map<
    string,
    LoadedManifest<ContentFileDescriptor> & { bytes: Uint8Array }
  >();
  private readonly specs: Map<number, PartitionSpec>;
  readonly fileSequences: LegacyFileSequences;
  private readonly compression: AvroCompression;
  private readonly changedPartitions: Set<string> | undefined;
  private partitionDetails?:
    | {
        limit: number;
        paths: Map<string, string>;
        metrics: Map<string, PartitionMetrics>;
      }
    | undefined;

  constructor(
    private readonly input: SnapshotManifestInput,
    private readonly previewWriter: PreviewManifestWriter | undefined,
  ) {
    this.specs = partitionSpecsById(input.table);
    this.fileSequences = new LegacyFileSequences(input.io, input.table);
    this.compression = avroWriteCompression(
      input.table.properties ?? {},
      'write.manifest',
      'gzip',
    );
    // Java omits the count for snapshots that import prewritten manifests.
    if (input.change.kind === 'files') {
      this.changedPartitions = new Set();
      const limit = propertyInt(
        input.table,
        'write.summary.partition-limit',
        0,
      );
      if (limit) {
        this.partitionDetails = {
          limit,
          paths: new Map<string, string>(),
          metrics: new Map<string, PartitionMetrics>(),
        };
      }
    }
  }

  recordChangedPartition(
    spec: PartitionSpec,
    file: ContentFileDescriptor,
    added: boolean,
    layout: HistoricalPartitionLayout | undefined,
  ): void {
    if (!this.changedPartitions) {
      return;
    }
    const id = spec['spec-id'];
    const key =
      spec.fields.length === 0
        ? String(id)
        : `${id}:${partitionKey(file.partition)}`;
    this.changedPartitions.add(key);
    const details = this.partitionDetails;
    if (!details) {
      return;
    }
    if (this.changedPartitions.size > details.limit) {
      this.partitionDetails = undefined;
      return;
    }
    if (!spec.fields.length) {
      return;
    }
    let path = details.paths.get(key);
    if (path === undefined) {
      try {
        const types =
          layout?.types ??
          partitionTypes(
            schemaForPartitionSpec(this.input.table, spec),
            spec,
            this.input.transformResolver,
          );
        path = partitionPath(spec, types)(file.partition);
      } catch {
        // A historical layout may have no printable partition representation.
        this.partitionDetails = undefined;
        return;
      }
      details.paths.set(key, path);
    }
    const metrics = details.metrics.get(path) ?? { ...emptyPartitionMetrics };
    updatePartitionMetrics(metrics, file, added);
    details.metrics.set(path, metrics);
  }

  partitionSummary(): Record<string, string> {
    if (!this.changedPartitions) {
      return {};
    }
    const summary: Record<string, string> = {
      'changed-partition-count': String(this.changedPartitions.size),
    };
    if (!this.partitionDetails || !this.changedPartitions.size) {
      return summary;
    }
    summary['partition-summaries-included'] = 'true';
    for (const [path, metrics] of this.partitionDetails.metrics) {
      const entries = Object.entries(metrics).flatMap(([key, count]) =>
        count > 0n ? [`${key}=${count}`] : [],
      );
      summary['partitions.' + path] = entries.join(',');
    }
    return summary;
  }

  importManifest({
    manifest,
    minimumDataSequence,
    copy,
    rewrite,
    files,
  }: PrewrittenManifest): ManifestFile[] {
    const { snapshotId, sequence, root, encryption } = this.input;
    if (rewrite) {
      return this.stage(
        this.spec(manifest.partitionSpecId),
        ManifestContent.Data,
        files.map((file) => ({
          status: EntryStatus.Added,
          snapshotId,
          dataSequenceNumber: null,
          fileSequenceNumber: null,
          file,
        })),
        undefined,
        rewrite,
      );
    }
    const assigned = {
      ...manifest,
      snapshotId,
      sequenceNumber: sequence,
      minSequenceNumber: minimumDataSequence ?? sequence,
    };
    if (!copy) {
      return [assigned];
    }
    const path = childLocation(root, `${randomUUID()}-m0.avro`);
    const { bytes, keyMetadata } = sealFile(copy.bytes, encryption);
    const staged = {
      ...assigned, path, length: BigInt(bytes.length), keyMetadata,
    };
    const decoded = decodeAvroManifest(
      copy.bytes, staged, this.spec(manifest.partitionSpecId), this.input.table,
    );
    this.pending.set(path, { bytes, ...decoded });
    return [staged];
  }

  /**
   * Encodes a manifest. While it is larger than the target size, its entries
   * are split in half.
   */
  stage(
    spec: PartitionSpec,
    content: ManifestContent,
    entries: ManifestEntry[],
    targetSizeBytes?: bigint,
    historicalLayout?: HistoricalPartitionLayout,
  ): ManifestFile[] {
    const { table, root, sequence, snapshotId, encryption } = this.input;
    const schema =
      historicalLayout?.schema ?? schemaForPartitionSpec(table, spec);
    const extension = table['format-version'] === 4 ? 'parquet' : 'avro';
    const path = childLocation(root, `${randomUUID()}-m0.${extension}`);
    const { bytes, manifest } = prepareManifest(
      {
        path,
        version: table['format-version'],
        schema,
        spec,
        content,
        sequence,
        snapshotId,
        entries,
        compression: this.compression,
      },
      this.previewWriter,
      encryption,
      historicalLayout,
      this.input.transformResolver,
    );
    if (
      targetSizeBytes !== undefined &&
      BigInt(bytes.length) > targetSizeBytes &&
      entries.length > 1
    ) {
      const midpoint = Math.floor(entries.length / 2);
      return [
        ...this.stage(
          spec,
          content,
          entries.slice(0, midpoint),
          targetSizeBytes,
          historicalLayout,
        ),
        ...this.stage(
          spec,
          content,
          entries.slice(midpoint),
          targetSizeBytes,
          historicalLayout,
        ),
      ];
    }
    this.pending.set(path, {
      bytes,
      entries,
      ...(historicalLayout && { historicalLayout }),
    });
    return [manifest];
  }

  discard(path: string): void {
    this.pending.delete(path);
  }

  /**
   * Reads a manifest's entries from this snapshot's staged manifests, the
   * caller's loaded manifests, or storage.
   */
  async readEntries(
    manifest: ManifestFile,
    spec: PartitionSpec,
  ): Promise<LoadedManifest<ContentFileDescriptor>> {
    return (
      this.pending.get(manifest.path) ??
      this.input.loaded?.get(manifest.path) ??
      loadManifest(this.input.io, manifest, spec, this.input.table)
    );
  }

  spec(id: number): PartitionSpec {
    return requirePartitionSpec(this.specs, id);
  }

  /**
   * Returns the final manifest list and the staged manifests it references, in
   * list order.
   */
  async finish(manifests: ManifestFile[]): Promise<{
    manifests: ManifestFile[];
    staged: { path: string; bytes: Uint8Array }[];
  }> {
    const { io, table, encryption, onManifest } = this.input;
    const staged: { path: string; bytes: Uint8Array }[] = [];
    for (const { path } of manifests) {
      const item = this.pending.get(path);
      if (!item) {
        continue;
      }
      if (table['format-version'] >= 3) {
        for (const { status, file } of item.entries) {
          if (
            status === EntryStatus.Existing &&
            file.content === FileContent.Data &&
            file.firstRowId == null
          ) {
            await checkUnassignedFileLineage(
              io, file, encryption?.kms, undefined, undefined,
              table['format-version'],
            );
          }
        }
      }
      onManifest?.(path, item.entries);
      staged.push({ path, bytes: item.bytes });
    }
    return { manifests, staged };
  }
}

interface PrepareManifest {
  path: string;
  version: FormatVersion;
  schema: Schema;
  spec: PartitionSpec;
  content: ManifestContent;
  sequence: bigint;
  snapshotId: bigint;
  entries: ManifestEntry[];
  compression: AvroCompression;
}

function prepareManifest(
  input: PrepareManifest,
  previewWriter: PreviewManifestWriter | undefined,
  encryption?: EncryptionWriter,
  historicalLayout?: HistoricalPartitionLayout,
  resolve?: TransformResolver,
): { bytes: Uint8Array; manifest: ManifestFile } {
  const {
    path,
    version,
    schema,
    spec,
    content,
    sequence,
    snapshotId,
    entries,
    compression,
  } = input;
  if (
    historicalLayout &&
    entries.some((entry) => entry.status === EntryStatus.Added)
  ) {
    validateRuntimePartitionLayout(
      schema,
      spec,
      historicalLayout.types,
      resolve,
    );
  }
  const types =
    historicalLayout?.types ?? partitionTypes(schema, spec, resolve);
  const encoded = previewWriter
    ? previewWriter(schema, spec, content, entries, types)
    : encodeManifestEntries(
        { version, schema, spec, content, sequenceNumber: sequence },
        entries,
        types,
        compression,
      );
  const { bytes, keyMetadata } = sealFile(encoded, encryption);
  const counts: [number, number, number] = [0, 0, 0];
  const records: [bigint, bigint, bigint] = [0n, 0n, 0n];
  let minimum = sequence;
  for (const entry of entries) {
    counts[entry.status]++;
    records[entry.status] += entry.file.recordCount;
    if (
      entry.status !== EntryStatus.Deleted &&
      entry.dataSequenceNumber != null &&
      entry.dataSequenceNumber < minimum
    ) {
      minimum = entry.dataSequenceNumber;
    }
  }
  return {
    bytes,
    manifest: {
      path,
      length: BigInt(bytes.length),
      partitionSpecId: spec['spec-id'],
      content,
      sequenceNumber: sequence,
      minSequenceNumber: minimum,
      snapshotId,
      addedFilesCount: counts[EntryStatus.Added],
      existingFilesCount: counts[EntryStatus.Existing],
      deletedFilesCount: counts[EntryStatus.Deleted],
      addedRowsCount: records[EntryStatus.Added],
      existingRowsCount: records[EntryStatus.Existing],
      deletedRowsCount: records[EntryStatus.Deleted],
      partitions: manifestPartitionSummaries(
        version, types, entries.map(({ file }) => file),
      ),
      keyMetadata,
      firstRowId: null,
      ...(previewWriter && { preview: true }),
    },
  };
}
