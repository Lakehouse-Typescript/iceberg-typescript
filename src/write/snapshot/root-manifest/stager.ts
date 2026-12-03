import {
  MIN_MANIFESTS_TO_MERGE, DEFAULT_MIN_MANIFESTS_TO_MERGE,
} from '../../../table/properties.js';
import { TrackedContent, trackingStatus } from '../../../manifests/wire.js';
import { randomUUID } from 'node:crypto';
import { maxMumblingBitmapPositions }
  from '../../../deletes/mumbling-bitmap.js';
import { sealFile } from '../../../encryption/index.js';
import { IcebergError } from '../../../errors.js';
import { allowsPrimitivePromotion } from '../../../table-evolution/index.js';
import { manifestTargetSize } from '../../../maintenance/manifests/merge.js';
import {
  EntryStatus,
  FileContent,
  partitionTypes,
  validateRuntimePartitionLayout,
} from '../../../manifests/index.js';
import type {
  ContentFileDescriptor, HistoricalPartitionLayout, ManifestEntry, ManifestFile,
} from '../../../manifests/index.js';
import {
  asLong, propertyInt, schemaFor, partitionSpecsById,
} from '../../../metadata/index.js';
import type { Field, PartitionSpec }
  from '../../../metadata/index.js';
import {
  relativizeMetadataPath, resolveMetadataPath, retainedMetadataPath,
} from '../../../metadata/location.js';
import type { V4SnapshotManifestOptions } from '../root-manifest.js';
import { V4FileStatistics } from '../../../manifests/v4/file-statistics.js';
import { readV4Leaf } from '../../../manifests/v4/read-tree.js';
import { v4VectorDataLocations } from '../../../manifests/v4/types.js';
import { encodeV4Manifest } from '../../../manifests/v4/codec.js';
import type { V4TrackedFile, V4Tracking } from '../../../manifests/v4/codec.js';
import type { V4FieldStats, V4ManifestWriteOptions, V4TrackedDataFile }
  from '../../../manifests/v4/types.js';
import { liveTracking, trackedFilePaths, v4DataEntry, v4DataSpec }
  from '../../../manifests/v4/data-files.js';
import { childLocation, schemaForPartitionSpec } from '../../index.js';
import {
  dataTracking, legacyTrackedManifest, partitionFields,
  partitionFieldsForWrite, trackedLeaf,
} from './tracking.js';

type LeafLayout =
  Pick<V4ManifestWriteOptions, 'schemaId' | 'contentStatsLayout'>;

export class V4ManifestStager {
  readonly staged: { path: string; bytes: Uint8Array }[] = [];
  private readonly rootEntries: V4TrackedFile[] = [];
  private readonly rootPartitionFields = new Map<number, Field>();
  private readonly rootInlineLimit: number;
  private readonly specs: Map<number, PartitionSpec>;
  private nextRowId: bigint;
  private readonly schemaId: number;
  private readonly statistics: V4FileStatistics;

  constructor(private readonly options: V4SnapshotManifestOptions) {
    const { table } = options;
    const first = table['next-row-id'];
    if (first === undefined) {
      throw new IcebergError('INVALID_METADATA', 'Missing v4 next-row-id');
    }
    this.nextRowId = first;
    this.schemaId = schemaFor(table)['schema-id'];
    this.statistics = new V4FileStatistics(table, options.transformResolver);
    this.specs = partitionSpecsById(table);
    this.rootInlineLimit = propertyInt(
      table,
      'commit.v4.root-inline-max-files',
      0,
    );
  }

  private allocate(rows: bigint): bigint {
    const first = this.nextRowId;
    this.nextRowId = asLong(first + rows, 'next row ID');
    return first;
  }

  spec(id: number): PartitionSpec {
    const spec = this.specs.get(id);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown manifest partition spec ${id}`,
      );
    }
    return spec;
  }

  trackedData(
    file: ContentFileDescriptor,
    spec: PartitionSpec,
    tracking: V4Tracking,
    fields: readonly Field[],
  ): V4TrackedDataFile {
    if (file.format === 'PUFFIN' || file.content !== FileContent.Data) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Invalid v4 data file ${file.path}`,
      );
    }
    const { table } = this.options;
    const vector = file.deletionVector;
    const adding =
      tracking.status === trackingStatus.Added &&
      tracking.fileSequenceNumber === undefined &&
      tracking.dataSequenceNumber === undefined;
    const location =
      v4VectorDataLocations.get(file) ??
      (adding
        ? relativizeMetadataPath(table.location, file.path)
        : retainedMetadataPath(table.location, file.path));
    return {
      contentType: TrackedContent.Data,
      tracking,
      fileFormat: file.format,
      location,
      fileSize: file.fileSize,
      recordCount: file.recordCount,
      keyMetadata: file.keyMetadata ?? undefined,
      splitOffsets: file.splitOffsets ?? undefined,
      sortOrderId: file.sortOrderId ?? undefined,
      ...(spec.fields.length && { specId: spec['spec-id'] }),
      ...(fields.length && {
        partition: new Map(
          fields.map((field) => [field.id, file.partition[field.name] ?? null]),
        ),
      }),
      ...(vector && {
        deletionVector: {
          ...vector,
          location: retainedMetadataPath(table.location, vector.location),
        },
      }),
      ...(file.columnFiles?.length && {
        columnFiles: file.columnFiles.map((column) => ({
          ...column,
          location: retainedMetadataPath(table.location, column.location),
        })),
      }),
      contentStats: this.statistics.forFile(file),
      tightStats: file.tightStats,
    };
  }

  direct(file: V4TrackedFile, fields: readonly Field[] = []): void {
    for (const field of fields) {
      if (!file.partition?.has(field.id)) {
        continue;
      }
      const previous = this.rootPartitionFields.get(field.id);
      if (!previous || previous.type === field.type) {
        this.rootPartitionFields.set(field.id, field);
      } else {
        if (
          typeof previous.type !== 'string' ||
          typeof field.type !== 'string'
        ) {
          throw new IcebergError('CORRUPT_DATA', 'Invalid v4 partition type');
        }
        if (allowsPrimitivePromotion(previous.type, field.type, 2)) {
          this.rootPartitionFields.set(field.id, field);
        } else if (!allowsPrimitivePromotion(field.type, previous.type, 2)) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Incompatible v4 partition field ID ${field.id}`,
          );
        }
      }
    }
    if (file.contentType === TrackedContent.Data) {
      this.rootEntries.push(file);
    } else {
      const contentStats = this.statistics.retainedManifestMetrics(
        file.contentStats,
      );
      const changed =
        file.tracking.deletedPositions !== undefined ||
        file.tracking.replacedPositions !== undefined;
      this.rootEntries.push({
        ...file,
        contentStats,
        tightStats: contentStats && (changed ? false : file.tightStats),
      });
    }
  }

  private trackEntries(
    spec: PartitionSpec,
    entries: readonly ManifestEntry[],
    layout?: HistoricalPartitionLayout,
  ) {
    const { table, transformResolver } = this.options;
    if (layout && entries.some((entry) => entry.status === EntryStatus.Added)) {
      validateRuntimePartitionLayout(
        layout.schema ?? schemaForPartitionSpec(table, spec),
        spec,
        layout.types,
        transformResolver,
      );
    }
    const types = layout?.types ?? partitionTypes(
      schemaForPartitionSpec(table, spec), spec, transformResolver,
    );
    const fields = partitionFieldsForWrite(
      table, spec, partitionFields(spec, types),
    );
    const tracked = entries.map((entry) =>
      this.trackedData(entry.file, spec, dataTracking(entry), fields),
    );
    return { fields, tracked };
  }

  rewriteLeaves(
    spec: PartitionSpec,
    entries: readonly ManifestEntry[],
    layout: HistoricalPartitionLayout | undefined,
    target: bigint,
  ): void {
    if (entries.length) {
      const { fields, tracked } = this.trackEntries(spec, entries, layout);
      this.writeSizedLeaves(spec, tracked, fields, target);
    }
  }

  async append(
    spec: PartitionSpec,
    entries: readonly ManifestEntry[],
    layout: HistoricalPartitionLayout | undefined,
    consolidate: boolean,
  ): Promise<void> {
    if (!entries.length) {
      return;
    }
    const { fields, tracked } = this.trackEntries(spec, entries, layout);
    const { sequence, table } = this.options;
    if (
      this.rootInlineLimit &&
      tracked.length +
        this.rootEntries.filter((file) =>
          file.contentType === TrackedContent.Data,
        ).length <=
        this.rootInlineLimit &&
      fields.every((field) => {
        const previous = this.rootPartitionFields.get(field.id);
        return previous === undefined || previous.type === field.type;
      })
    ) {
      for (const file of tracked) {
        this.direct(
          {
            ...file,
            tracking: {
              ...file.tracking,
              dataSequenceNumber: file.tracking.dataSequenceNumber ?? sequence,
              fileSequenceNumber: sequence,
              firstRowId:
                file.tracking.firstRowId ?? this.allocate(file.recordCount),
            },
          },
          fields,
        );
      }
      return;
    }
    if (
      consolidate &&
      table.properties?.['commit.v4.manifest-merge.enabled']?.toLowerCase() ===
        'true' &&
      (await this.mergeLeaves(spec, tracked, fields))
    ) {
      return;
    }
    this.writeSizedLeaves(spec, tracked, fields, manifestTargetSize(table));
  }

  private async mergeLeaves(
    spec: PartitionSpec,
    additions: readonly V4TrackedFile[],
    fields: readonly Field[],
  ): Promise<boolean> {
    const { io, table } = this.options;
    const minimum = Math.max(
      2,
      propertyInt(
        table, MIN_MANIFESTS_TO_MERGE, DEFAULT_MIN_MANIFESTS_TO_MERGE,
      ),
    );
    const target = manifestTargetSize(table);
    const candidates = this.rootEntries
      .filter(
        (file) =>
          file.contentType === TrackedContent.DataManifest &&
          file.tracking.status === trackingStatus.Existing &&
          file.manifestInfo.formatVersion === 4 &&
          !file.manifestInfo.dv &&
          !file.columnFiles?.length &&
          !this.statistics.hasDerivedManifestMetrics(file.contentStats) &&
          (file.specId === spec['spec-id'] ||
            (file.specId === undefined && spec.fields.length === 0)),
      )
      .sort((a, b) => {
        if (a.fileSize === b.fileSize) {
          return 0;
        }
        if (a.fileSize < b.fileSize) {
          return -1;
        }
        return 1;
      });
    const selected: V4TrackedFile[] = [];
    let bytes = 0n;
    for (const candidate of candidates) {
      if (bytes + candidate.fileSize > target) {
        break;
      }
      selected.push(candidate);
      bytes += candidate.fileSize;
    }
    if (selected.length < minimum - 1) {
      return false;
    }

    const types = new Map(fields.map((field) => [field.id, field.type]));
    const existing: V4TrackedFile[] = [];
    for (const file of selected) {
      const leaf = await readV4Leaf(io, table, file);
      if (
        leaf.schemaId !== this.schemaId ||
        leaf.partitionFields.length !== types.size ||
        leaf.partitionFields.some((field) => types.get(field.id) !== field.type)
      ) {
        return false;
      }
      let firstRowId = file.tracking.firstRowId;
      for (const raw of leaf.files) {
        const assigned = raw.tracking.firstRowId ?? firstRowId;
        if (raw.tracking.firstRowId === undefined && firstRowId !== undefined) {
          firstRowId = asLong(
            firstRowId + raw.recordCount,
            'next inherited row ID',
          );
        }
        if (!liveTracking(raw)) {
          continue;
        }
        if (
          v4DataSpec(table, raw, file.specId)['spec-id'] !== spec['spec-id']
        ) {
          return false;
        }
        const entry = v4DataEntry(
          table, raw, spec, file, assigned, leaf.schemaId,
        );
        const rewritten = this.trackedData(
          entry.file,
          spec,
          { ...dataTracking(entry), status: trackingStatus.Existing },
          fields,
        );
        if (
          (raw.contentStats?.size ?? 0) > (rewritten.contentStats?.size ?? 0)
        ) {
          return false;
        }
        existing.push(rewritten);
      }
    }
    if (!this.writeLeaf(spec, [...additions, ...existing], fields, target)) {
      return false;
    }
    const merged = new Set(selected);
    for (let i = this.rootEntries.length - 1; i >= 0; i--) {
      const entry = this.rootEntries[i];
      if (entry && merged.has(entry)) {
        this.rootEntries.splice(i, 1);
      }
    }
    return true;
  }

  modified(
    file: ContentFileDescriptor,
    entry: ManifestEntry,
    spec: PartitionSpec,
    fields: readonly Field[],
  ): void {
    const tracking: V4Tracking = {
      ...dataTracking(entry),
      status: trackingStatus.Modified,
      modifiedSnapshotId: this.options.snapshotId,
      dataSequenceNumber: undefined,
    };
    this.writeLeaf(
      spec,
      [this.trackedData(file, spec, tracking, fields)],
      fields,
    );
  }

  writeSizedLeaves(
    spec: PartitionSpec,
    tracked: readonly V4TrackedFile[],
    fields: readonly Field[],
    target: bigint,
    layout?: LeafLayout,
  ): void {
    const limit = tracked.length > 1 ? target : undefined;
    if (this.writeLeaf(spec, tracked, fields, limit, layout)) {
      return;
    }
    const midpoint = Math.ceil(tracked.length / 2);
    this.writeSizedLeaves(
      spec, tracked.slice(0, midpoint), fields, target, layout,
    );
    this.writeSizedLeaves(
      spec, tracked.slice(midpoint), fields, target, layout,
    );
  }

  private writeLeaf(
    spec: PartitionSpec,
    tracked: readonly V4TrackedFile[],
    fields: readonly Field[],
    limit?: bigint,
    layout?: LeafLayout,
  ): boolean {
    if (tracked.length > maxMumblingBitmapPositions) {
      return false;
    }
    const { root, encryption } = this.options;
    const bytes = encodeV4Manifest(tracked, {
      schemaId: layout?.schemaId ?? this.schemaId,
      partitionFields: fields,
      ...(layout
        ? { contentStatsLayout: layout.contentStatsLayout }
        : { contentStatsFields: this.statistics.schema(tracked) }),
    });
    const leaf = sealFile(bytes, encryption);
    if (limit !== undefined && BigInt(leaf.bytes.byteLength) > limit) {
      return false;
    }
    const path = childLocation(root, `${randomUUID()}-m0.parquet`);
    this.staged.push({ path, bytes: leaf.bytes });
    this.referenceLeaf(
      path, BigInt(leaf.bytes.byteLength), leaf.keyMetadata, tracked,
      spec['spec-id'], layout ? undefined : this.statistics.tightLeafBounds(
        tracked,
      ),
    );
    return true;
  }

  private referenceLeaf(
    path: string,
    size: bigint,
    keyMetadata: Uint8Array | null,
    tracked: readonly V4TrackedFile[],
    specId: number | undefined,
    bounds?: ReadonlyMap<number, V4FieldStats>,
  ): void {
    const { table, files } = this.options;
    const inheritedRows = tracked.reduce(
      (rows, file) =>
        rows + (file.tracking.firstRowId === undefined ? file.recordCount : 0n),
      0n,
    );
    const firstRowId = this.allocate(inheritedRows);
    files?.addDependencies(
      path,
      tracked.flatMap(trackedFilePaths).map(
        (location) => resolveMetadataPath(table.location, location),
      ),
    );
    this.direct(trackedLeaf(
      this.options,
      path, size, keyMetadata, tracked, firstRowId, specId, bounds,
    ));
  }

  legacy(
    manifest: ManifestFile,
    importing: boolean,
    verifyRowCount?: (file: ContentFileDescriptor) => Promise<void>,
  ): Promise<V4TrackedFile> {
    return legacyTrackedManifest(
      this.options,
      manifest,
      importing,
      (id) => this.spec(id),
      (rows) => this.allocate(rows),
      verifyRowCount,
    );
  }

  finish() {
    const { table, path, encryption } = this.options;
    const fields = [...this.rootPartitionFields.values()];
    const bytes = encodeV4Manifest(this.rootEntries, {
      schemaId: this.schemaId,
      partitionFields: fields,
      contentStatsFields: this.statistics.schema(this.rootEntries),
    });
    const secured = sealFile(bytes, encryption);
    const dependencies = this.rootEntries.flatMap(trackedFilePaths).map(
      (location) => resolveMetadataPath(table.location, location),
    );
    this.staged.push({ path, bytes: secured.bytes });
    return {
      nextRowId: this.nextRowId,
      staged: this.staged,
      keyMetadata: secured.keyMetadata,
      dependencies,
    };
  }
}
