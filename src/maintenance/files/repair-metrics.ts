import { requiredValue } from '../../required-value.js';
import { CommitConflictError } from '../../commit/errors.js';
import { IcebergError } from '../../errors.js';
import { geospatialType } from '../../geospatial/index.js';
import { nestedValue } from '../../metadata/schema/fields.js';
import {
  defaultNameMappingProperty, parseNameMapping,
} from '../../metadata/name-mapping.js';
import {
  mainBranch, partitionSpecsById, schemaFor, usesV4RootManifests,
} from '../../metadata/index.js';
import { matchesExpectedSnapshot, writeBranchSnapshot }
  from '../../metadata/snapshot/index.js';
import { LONG_MAX } from '../../metadata/schema/values.js';
import type {
  LongLike, PartitionSpec, Schema, Snapshot, TableMetadata,
} from '../../metadata/index.js';
import { withReadSignal, type FileIO } from '../../io/files/file-io.js';
import { withReadBudget } from '../../io/read/budget.js';
import { checkFileAttachments } from '../../io/checks/file-attachments.js';
import { readRowBatches } from '../../io/read/data-file.js';
import type { ReadProjection } from '../../io/read/projection.js';
import type { ReadLimits } from '../../io/read/limits.js';
import {
  colocatedDeletionFile, EntryStatus, FileContent, loadManifest,
  type ContentFileDescriptor, type ManifestEntry,
} from '../../manifests/index.js';
import { loadSnapshotManifests } from '../../manifests/snapshot-manifests.js';
import { v4VectorDataLocations } from '../../manifests/v4/types.js';
import { v4StatsFieldSupported } from '../../manifests/v4/stats-schema.js';
import { fileMetricsCollector, metricsColumns } from '../../metrics/index.js';
import { isFloatingBound } from '../../metrics/bounds-values.js';
import {
  orcPrivateFields, orcTablePolicy,
} from '../../orc/table-encryption.js';
import { positionSchema } from '../../scan/delete-files/positions.js';
import type { DeleteOptions } from '../../write/delete/index.js';
import type { PreparedChange } from '../../write/index.js';
import {
  addSnapshotFileTotals, emptySnapshotTotals,
} from '../../write/snapshot/summary.js';
import { manifestTargetSize } from '../manifests/merge.js';
import type { ManifestRewrite } from '../manifests/rewrite.js';

export interface RepairFileMetricsOptions extends DeleteOptions {
  /** Set false to publish a repair snapshot. Defaults to true. */
  dryRun?: boolean;
  /** Also recompute column metrics using the current metrics configuration. */
  repairColumnMetrics?: boolean;
  expectedSnapshotId?: LongLike | null;
  readLimits?: ReadLimits;
}

type ColumnMetricName = 'columnSizes' | 'valueCounts' | 'nullCounts' |
  'lowerBounds' | 'upperBounds';
type MetricName = 'recordCount' | 'fileSize' | ColumnMetricName;

export interface FileMetricsRepair {
  path: string;
  manifest: string;
  fields: readonly MetricName[];
}

export interface FileMetricsRepairReport {
  snapshotId: bigint | null;
  dryRun: boolean;
  entries: readonly FileMetricsRepair[];
  manifests: readonly string[];
  skipped: readonly {
    path: string;
    reason: 'unreadable' | 'row-id-allocation' | 'inherited-delete-manifest' |
      'position-aligned-files';
  }[];
}

export interface FileMetricsRepairResult<Table>
  extends FileMetricsRepairReport {
  table: Table;
}

export function fileMetricsRepairSnapshot(
  table: TableMetadata,
  { branch = mainBranch, expectedSnapshotId }: RepairFileMetricsOptions,
): Snapshot | undefined {
  const snapshot = writeBranchSnapshot(table, branch);
  if (!matchesExpectedSnapshot(
    snapshot, expectedSnapshotId, 'expectedSnapshotId',
  )) {
    throw new CommitConflictError('File metrics repair snapshot changed');
  }
  return snapshot;
}

type Collector = ReturnType<typeof fileMetricsCollector>;
type ColumnMetrics = ReturnType<Collector['finish']>;

function replaceMetrics<T>(
  stored: ReadonlyMap<number, T> | null | undefined,
  actual: ReadonlyMap<number, T> | null | undefined,
  inspected: ReadonlySet<number>,
): Map<number, T> | null {
  const result = new Map(stored);
  for (const id of inspected) {
    result.delete(id);
  }
  for (const [id, value] of actual ?? []) {
    if (inspected.has(id)) {
      result.set(id, value);
    }
  }
  return result.size ? result : null;
}

function repairColumns(
  file: ContentFileDescriptor,
  schema: Schema,
  physical: ReadonlySet<number>,
  measured: ColumnMetrics,
  nativeV4: boolean,
): Partial<ContentFileDescriptor> {
  const inspected = new Set(physical);
  const bounds = new Set(physical);
  const nulls = new Set(physical);
  for (const { id, type, repeated, path } of metricsColumns(schema)) {
    if (repeated) {
      inspected.delete(id);
      bounds.delete(id);
    } else if (isFloatingBound(type) || geospatialType(type)) {
      bounds.delete(id);
    }
    if (repeated || (nativeV4 && path.every(({ required }) => required))) {
      nulls.delete(id);
    }
  }
  for (const id of file.nanCounts?.keys() ?? []) {
    bounds.delete(id);
  }
  const position = file.content === FileContent.PositionDeletes;
  const dataPathId = requiredValue(
    positionSchema.fields[0],
    "repairColumns fields element",
  ).id;
  if (position) {
    const low = measured.lowerBounds?.get(dataPathId);
    const high = measured.upperBounds?.get(dataPathId);
    if (!low || !high || Buffer.compare(low, high) !== 0) {
      measured.lowerBounds = null;
      measured.upperBounds = null;
    }
  }
  return {
    ...(!nativeV4 && measured.columnSizes && {
      columnSizes: replaceMetrics(
        file.columnSizes, measured.columnSizes, inspected,
      ),
    }),
    ...(nativeV4 && {
      totalBytes: replaceMetrics(
        file.totalBytes, measured.totalBytes, inspected,
      ),
    }),
    valueCounts: replaceMetrics(
      file.valueCounts, position ? null : measured.valueCounts, inspected,
    ),
    nullCounts: replaceMetrics(
      file.nullCounts, position ? null : measured.nullCounts, nulls,
    ),
    lowerBounds: replaceMetrics(file.lowerBounds, measured.lowerBounds, bounds),
    upperBounds: replaceMetrics(file.upperBounds, measured.upperBounds, bounds),
    ...(file.deletionVector && { tightStats: false }),
  };
}

interface RepairReadOptions {
  file: ContentFileDescriptor;
  schema: Schema;
  spec: PartitionSpec;
  table: TableMetadata;
  options: RepairFileMetricsOptions;
}

async function inspectMetrics(
  io: FileIO,
  { file, schema, spec, table, options }: RepairReadOptions,
): Promise<ContentFileDescriptor> {
  const bytes = io.readRange && io.size ? undefined : await io.read(file.path);
  const size = bytes ? BigInt(bytes.length) : await io.size?.(file.path);
  if (!size) {
    throw new IcebergError('CORRUPT_DATA', `Empty file ${file.path}`);
  }
  const source = bytes ? { read: async () => bytes } : io;
  const { columnFiles, ...base } = file;
  const collect = options.repairColumnMetrics && file.format !== 'AVRO' &&
    !columnFiles?.length;
  const nativeV4 = usesV4RootManifests(table);
  const input = collect ? schema : { ...schema, fields: [] };
  const mapping = table.properties?.[defaultNameMappingProperty];
  const projection: ReadProjection = {
    ...(mapping !== undefined && { nameMapping: parseNameMapping(mapping) }),
    ...(options.readLimits && { readLimits: options.readLimits }),
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
  };
  let statistics: { collector: Collector; fields: Set<number> } | undefined;
  let columnSizes: ReadonlyMap<number, bigint> | undefined;
  if (collect) {
    const policy = file.format === 'ORC' && orcTablePolicy(table);
    const excluded = policy ? orcPrivateFields(schema, policy.keys) : undefined;
    projection.includeColumnSizes = true;
    projection.onFileLayout = (layout) => {
      const fields = new Set(
        [...layout.fieldIds].filter(
          (id) =>
            !excluded?.has(id) && (!nativeV4 || v4StatsFieldSupported(id)),
        ),
      );
      const collector = fileMetricsCollector(
        schema,
        file.content === FileContent.PositionDeletes
          ? { 'write.metadata.metrics.default': 'full' }
          : table.properties,
        fields,
        nestedValue,
        spec,
        table['sort-orders']?.find(
          (order) => order['order-id'] === file.sortOrderId,
        ),
        nativeV4,
      );
      statistics = { collector, fields };
      columnSizes = layout.columnSizes;
    };
  }
  let recordCount = 0n;
  for await (const batch of readRowBatches(
    source, { ...base, fileSize: size }, input, projection,
    options.encryption, table,
  )) {
    if (statistics || batch.rowCount === undefined) {
      for (const row of batch) {
        statistics?.collector.add(row);
        recordCount++;
      }
    } else {
      recordCount += BigInt(batch.rowCount);
    }
  }
  const repaired: ContentFileDescriptor = {
    ...file,
    fileSize: size,
    recordCount,
    ...(statistics && repairColumns(
      file,
      schema,
      statistics.fields,
      statistics.collector.finish(columnSizes),
      nativeV4,
    )),
  };
  const vectorTarget = v4VectorDataLocations.get(file);
  if (vectorTarget !== undefined) {
    v4VectorDataLocations.set(repaired, vectorTarget);
  }
  return repaired;
}

function changedMetrics(
  file: ContentFileDescriptor,
  repaired: ContentFileDescriptor,
): MetricName[] {
  const changed: MetricName[] = [];
  const scalarNames: readonly ('fileSize' | 'recordCount')[] = [
    'fileSize', 'recordCount',
  ];
  for (const name of scalarNames) {
    if (file[name] !== repaired[name]) {
      changed.push(name);
    }
  }
  const columnNames: readonly ColumnMetricName[] = [
    'columnSizes', 'valueCounts', 'nullCounts', 'lowerBounds', 'upperBounds',
  ];
  for (const name of columnNames) {
    const after = repaired[name];
    const before = file[name];
    if ((before?.size ?? 0) !== (after?.size ?? 0) ||
      [...(after ?? [])].some(([id, value]) => {
        const previous = before?.get(id);
        return value instanceof Uint8Array && previous instanceof Uint8Array
          ? Buffer.compare(value, previous) !== 0
          : value !== previous;
      })) {
      changed.push(name);
    }
  }
  return changed;
}

export async function planFileMetricsRepair(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot | undefined,
  options: RepairFileMetricsOptions,
): Promise<{
  report: FileMetricsRepairReport;
  change?: PreparedChange & { rewrite: ManifestRewrite };
}> {
  const entries: FileMetricsRepair[] = [];
  const manifests = new Set<string>();
  const skipped: FileMetricsRepairReport['skipped'][number][] = [];
  const report: FileMetricsRepairReport = {
    snapshotId: snapshot?.['snapshot-id'] ?? null,
    dryRun: options.dryRun !== false,
    entries,
    get manifests() { return [...manifests]; },
    skipped,
  };
  options.signal?.throwIfAborted();
  if (!snapshot) {
    return { report };
  }
  const read = withReadBudget(
    withReadSignal(io, options.signal), options.readLimits?.inFlightReadBytes,
  );
  const specs = partitionSpecsById(table);
  const prior = await loadSnapshotManifests(
    read, snapshot, table, options.encryption, options.readLimits,
  );
  const groups: ManifestRewrite['groups'] = [];
  const kept: ManifestRewrite['kept'] = [];
  const totals = emptySnapshotTotals();
  const snapshots = new Map<bigint | null, number | undefined>(
    table.snapshots?.map((item) => [
      item['snapshot-id'], item['schema-id'],
    ]),
  );
  for (const manifest of prior) {
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing partition spec ${manifest.partitionSpecId}`,
      );
    }
    const loaded = await loadManifest(
      read, manifest, spec, table, false, options.readLimits,
    );
    const countBefore = entries.length;
    const live = loaded.entries.filter(
      ({ status }) => status !== EntryStatus.Deleted,
    );
    const rewritten: ManifestEntry[] = [];
    for (const entry of live) {
      options.signal?.throwIfAborted();
      const { file } = entry;
      const origin = snapshots.get(entry.snapshotId);
      const schemaId = origin ?? manifest.schemaId;
      const schema = file.content === FileContent.PositionDeletes
        ? positionSchema
        : (table.schemas?.find((item) => item['schema-id'] === schemaId) ??
          loaded.embeddedSchema ?? schemaFor(table));
      const next = await repairEntry(
        read, { file, schema, spec, table, options },
        manifest.path, entries, skipped,
      );
      addSnapshotFileTotals(totals, next);
      const vector = colocatedDeletionFile(next);
      if (vector) {
        addSnapshotFileTotals(totals, vector);
      }
      rewritten.push({ ...entry, file: next, status: EntryStatus.Existing });
    }
    if (entries.length > countBefore) {
      manifests.add(manifest.path);
      groups.push({
        spec, content: manifest.content, entries: rewritten,
        historicalLayout: loaded.historicalLayout,
      });
    } else {
      kept.push(manifest);
    }
  }
  if (!groups.length || report.dryRun) {
    return { report };
  }
  const summary = {
    operation: 'replace',
    'manifests-replaced': String(manifests.size),
    'manifests-kept': String(kept.length),
    'entries-repaired': String(entries.length),
    ...Object.fromEntries(Object.entries(totals)
      .filter(([, value]) => value >= 0n && value <= LONG_MAX)
      .map(([key, value]) => [key, String(value)])),
  };
  const rewrite = {
    groups, kept, summary, targetSizeBytes: manifestTargetSize(table),
  };
  return {
    report,
    change: { groups: [], removed: [], created: [], summary, rewrite },
  };
}

async function repairEntry(
  io: FileIO,
  settings: RepairReadOptions,
  manifest: string,
  entries: FileMetricsRepair[],
  skipped: FileMetricsRepairReport['skipped'][number][],
): Promise<ContentFileDescriptor> {
  const { file, table, options } = settings;
  if (file.format === 'PUFFIN') {
    return file;
  }
  let repaired: ContentFileDescriptor;
  try {
    repaired = await inspectMetrics(io, settings);
  } catch {
    options.signal?.throwIfAborted();
    skipped.push({ path: file.path, reason: 'unreadable' });
    return file;
  }
  const fields = changedMetrics(file, repaired);
  if (!fields.length) {
    return file;
  }
  if (
    usesV4RootManifests(table) && file.content !== FileContent.Data
  ) {
    skipped.push({ path: file.path, reason: 'inherited-delete-manifest' });
    return file;
  }
  if (file.firstRowId != null && repaired.recordCount > file.recordCount) {
    skipped.push({ path: file.path, reason: 'row-id-allocation' });
    return file;
  }
  if (repaired.recordCount !== file.recordCount) {
    try {
      await checkFileAttachments(io, repaired, {
        encryption: options.encryption,
        maxVectorBytes: options.readLimits?.puffinBlobBytes,
      });
    } catch {
      options.signal?.throwIfAborted();
      skipped.push({ path: file.path, reason: 'position-aligned-files' });
      return file;
    }
    if (usesV4RootManifests(table)) {
      repaired.tightStats = false;
    }
  }
  entries.push({ path: file.path, manifest, fields });
  return repaired;
}

