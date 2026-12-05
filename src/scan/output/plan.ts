import { IcebergError } from '../../errors.js';
import { projectionPath } from '../../metadata/schema/fields.js';
import type { ColumnReference } from '../../metadata/schema/fields.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import { indexSchema } from '../../metadata/index.js';
import type { PartitionSpec, Schema } from '../../metadata/index.js';
import type { FileScanTask, PlanOptions } from '../planning/index.js';

export function selectedStats(
  schema: Schema,
  columns: readonly ColumnReference[],
  caseSensitive: boolean,
): ReadonlySet<number> {
  const ids = new Set<number>();
  for (const column of columns) {
    const field = projectionPath(schema.fields, column, caseSensitive)?.at(-1);
    if (!field) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown statistics column ${String(column)}`,
      );
    }
    const nested = indexSchema({
      type: 'struct',
      'schema-id': schema['schema-id'],
      fields: [field],
    });
    for (const id of nested.keys()) {
      ids.add(id);
    }
  }
  return ids;
}

function projectFileStats(
  file: ContentFileDescriptor,
  ids: ReadonlySet<number>,
): ContentFileDescriptor {
  if (ids.size === 0) {
    const projected = { ...file };
    delete projected.totalBytes;
    delete projected.columnSizes;
    delete projected.valueCounts;
    delete projected.nullCounts;
    delete projected.nanCounts;
    delete projected.lowerBounds;
    delete projected.upperBounds;
    return projected;
  }
  const pick = <T>(metrics: ReadonlyMap<number, T>): Map<number, T> => {
    const selected = new Map<number, T>();
    for (const [id, value] of metrics) {
      if (ids.has(id)) {
        selected.set(id, value);
      }
    }
    return selected;
  };
  return {
    ...file,
    ...(file.columnSizes && { columnSizes: pick(file.columnSizes) }),
    ...(file.valueCounts && { valueCounts: pick(file.valueCounts) }),
    ...(file.nullCounts && { nullCounts: pick(file.nullCounts) }),
    ...(file.nanCounts && { nanCounts: pick(file.nanCounts) }),
    ...(file.totalBytes && { totalBytes: pick(file.totalBytes) }),
    ...(file.lowerBounds && { lowerBounds: pick(file.lowerBounds) }),
    ...(file.upperBounds && { upperBounds: pick(file.upperBounds) }),
  };
}

export type FileTaskProjection = (
  task: FileScanTask,
  statsReady?: true,
) => FileScanTask;

export async function fileTaskProjection(
  schema: Schema,
  specs: readonly PartitionSpec[],
  changed: ReadonlySet<number>,
  options: PlanOptions,
  partitionResidual?: (task: FileScanTask) => PlanOptions['where'],
): Promise<FileTaskProjection> {
  const predicate = options.ignoreResiduals ? undefined : options.where;
  const ids =
    options.statsFields &&
    selectedStats(schema, options.statsFields, options.caseSensitive ?? true);
  if (!predicate && !ids) {
    return (task) => task;
  }
  let resolveResidual = predicate ? partitionResidual : undefined;
  if (predicate && !resolveResidual && specs.some((spec) =>
    spec.fields.some((field) => field.transform !== 'void'),
  )) {
    const { fileTaskResidual } = await import('../planning/file-residual.js');
    resolveResidual = await fileTaskResidual(
      schema, specs, changed, options, predicate,
    );
  }
  return (task, statsReady) => {
    const residual = resolveResidual ? resolveResidual(task) : predicate;
    const projected =
      ids && (!statsReady || task.deletes.length)
        ? {
            ...task,
            file: statsReady ? task.file : projectFileStats(task.file, ids),
            deletes: task.deletes.length
              ? task.deletes.map((deletion) => ({
                  ...deletion,
                  file: projectFileStats(deletion.file, ids),
                }))
              : task.deletes,
          }
        : task;
    return residual ? { ...projected, residual } : projected;
  };
}
