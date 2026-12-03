import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { nestedValue } from '../../metadata/schema/fields.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ContentFileDescriptor, ManifestEntry }
  from '../../manifests/index.js';
import { schemaFor, partitionSpecsById } from '../../metadata/index.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import { fileMetricsCollector, hasBounds, metricsColumns }
  from '../../metrics/index.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import {
  orcPrivateFields, orcTablePolicy,
} from '../../orc/table-encryption.js';
import { planSnapshotFiles } from '../../scan/planning/snapshot-plan.js';
import type { FileScanTask } from '../../scan/planning/index.js';
import { scanPlannedRowsWithPosition } from '../../scan/index.js';
import { v4VectorDataLocations } from '../../manifests/v4/types.js';

interface RefreshOptions {
  signal?: AbortSignal | undefined;
  encryption?: EncryptionOptions | undefined;
  orc?: OrcReadOptions | undefined;
}

type Collector = ReturnType<typeof fileMetricsCollector>;

function refreshFile(
  file: ContentFileDescriptor,
  {
    valueCounts,
    nullCounts,
    nanCounts,
    lowerBounds,
    upperBounds,
    totalBytes,
  }: ReturnType<Collector['finish']>,
): ContentFileDescriptor {
  if (!valueCounts?.size) {
    return file;
  }
  const combine = <T>(
    previous: Map<number, T> | null | undefined,
    measured: Map<number, T> | null | undefined,
  ): Map<number, T> | null => {
    const merged = new Map(previous);
    for (const id of valueCounts.keys()) {
      merged.delete(id);
    }
    if (measured) {
      for (const [id, value] of measured) {
        merged.set(id, value);
      }
    }
    return merged.size ? merged : null;
  };
  // Unmeasured stats-only fields and opaque values keep their current metrics
  // and tightness.
  const tightStats =
    file.tightStats === true ||
    [
      file.valueCounts,
      file.nullCounts,
      file.nanCounts,
      file.lowerBounds,
      file.upperBounds,
    ].every(
      (values) =>
        !values || [...values.keys()].every((id) => valueCounts.has(id)),
    );
  const refreshed = {
    ...file,
    tightStats,
    valueCounts: combine(file.valueCounts, valueCounts),
    nullCounts: combine(file.nullCounts, nullCounts),
    nanCounts: combine(file.nanCounts, nanCounts),
    lowerBounds: combine(file.lowerBounds, lowerBounds),
    upperBounds: combine(file.upperBounds, upperBounds),
    totalBytes: combine(file.totalBytes, totalBytes),
  };
  const vectorTarget = v4VectorDataLocations.get(file);
  if (vectorTarget !== undefined) {
    v4VectorDataLocations.set(refreshed, vectorTarget);
  }
  return refreshed;
}

export async function refreshV4ManifestStatistics(
  io: FileIO,
  table: TableMetadata,
  snapshot: Snapshot,
  entries: readonly ManifestEntry[],
  { signal, encryption, orc }: RefreshOptions,
): Promise<void> {
  const schema = schemaFor(table);
  const policy = orcTablePolicy(table);
  const privateFields = policy && orcPrivateFields(schema, policy.keys);
  const columns = metricsColumns(schema).filter(
    (column) =>
      !column.repeated &&
      !privateFields?.has(column.id) &&
      hasBounds(column.type) &&
      column.path.every((parent) => parent.type !== 'file'),
  );
  const fields = new Set(columns.map((column) => column.id));
  if (!fields.size || !entries.length) {
    return;
  }
  const selected = new Map(entries.map((entry) => [entry.file.path, entry]));
  const tasks = (
    await planSnapshotFiles(io, table, snapshot, schema, { encryption })
  ).filter((task) => selected.has(task.file.path));
  if (tasks.length !== selected.size) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Could not plan all selected files for v4 statistics refresh',
    );
  }
  const specs = partitionSpecsById(table);
  const collector = ({ file, specId }: FileScanTask): Collector => {
    const spec = specs.get(specId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Unknown partition spec during v4 statistics refresh',
      );
    }
    return fileMetricsCollector(
      schema,
      table.properties,
      fields,
      nestedValue,
      spec,
      table['sort-orders']?.find(
        (order) => order['order-id'] === file.sortOrderId,
      ),
      true,
    );
  };

  const refreshed = new Set<string>();
  const finish = (task: FileScanTask, measured: Collector): void => {
    const entry = requiredValue(
      selected.get(task.file.path),
      "finish lookup result",
    );
    entry.file = refreshFile(entry.file, measured.finish());
    refreshed.add(task.file.path);
  };
  let active: { task: FileScanTask; measured: Collector } | undefined;
  for await (const { task, row } of scanPlannedRowsWithPosition(
    io,
    table,
    schema,
    {
      columns: columns.map((column) => column.path.map((field) => field.name)),
      ...(encryption && { encryption }),
      ...(signal && { signal }),
      ...(orc && { orc: { ...orc, missingKey: 'error' } }),
    },
    tasks,
    undefined,
    [snapshot],
  )) {
    if (!active || active.task !== task) {
      if (active) {
        finish(active.task, active.measured);
      }
      active = { task, measured: collector(task) };
    }
    active.measured.add(row);
  }
  if (active) {
    finish(active.task, active.measured);
  }
  for (const task of tasks) {
    if (!refreshed.has(task.file.path)) {
      finish(task, collector(task));
    }
  }
}
