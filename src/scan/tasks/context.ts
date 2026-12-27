import { isDeepStrictEqual } from 'node:util';
import { IcebergError } from '../../errors.js';
import { schemaFor } from '../../metadata/index.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import { scanSchema } from '../planning/scan-schema.js';
import { assertScanPredicateDepth } from '../predicate-depth.js';
import { clonePredicate } from '../../predicate/clone.js';
import type { ScanOptions } from '../planning/options.js';
import type {
  FileScanTask,
  PlanOptions,
  ScanTaskContext,
} from '../planning/plan-types.js';

const emptyPlans = new WeakMap<readonly FileScanTask[], ScanTaskContext>();

export function scanTaskContext(
  metadata: TableMetadata,
  snapshot: Snapshot | undefined,
  options: PlanOptions,
): ScanTaskContext {
  if (options.where) {
    assertScanPredicateDepth(options.where);
  }
  return {
    ...(metadata['table-uuid'] && { tableUuid: metadata['table-uuid'] }),
    tableLocation: metadata.location,
    metadataUpdatedAt: metadata['last-updated-ms'],
    ...(metadata['current-schema-id'] !== undefined && {
      currentSchemaId: metadata['current-schema-id'],
    }),
    ...(metadata['last-sequence-number'] !== undefined && {
      lastSequenceNumber: metadata['last-sequence-number'],
    }),
    schemaId: (snapshot
      ? scanSchema(metadata, snapshot, options)
      : schemaFor(metadata))['schema-id'],
    snapshotId: snapshot?.['snapshot-id'] ?? null,
    ...(options.where && { where: clonePredicate(options.where) }),
    caseSensitive: options.caseSensitive !== false,
  };
}

export function bindScanTasks(
  tasks: FileScanTask[],
  context: ScanTaskContext,
): FileScanTask[] {
  if (tasks.length === 0) {
    emptyPlans.set(tasks, context);
  } else {
    for (const task of tasks) {
      task.scanContext = context;
    }
  }
  return tasks;
}

export function retainEmptyScanContext(
  source: readonly FileScanTask[],
  result: FileScanTask[],
): FileScanTask[] {
  const context = emptyPlans.get(source);
  if (context) {
    emptyPlans.set(result, context);
  }
  return result;
}

export function plannedScanOptions<Options extends ScanOptions<object>>(
  options: Options, tasks: readonly FileScanTask[] | undefined,
): Options {
  if (!tasks) {
    return options;
  }
  const context = tasks[0]?.scanContext ?? emptyPlans.get(tasks);
  const where = options.where ??
    (context?.metadataFilter ? context.where : undefined);
  if (where) {
    assertScanPredicateDepth(where);
  }
  if (!context?.where && !where) {
    return options;
  }
  // Normalize binary literals before both context and residual comparisons.
  return {
    ...options,
    ...(where && { where: clonePredicate(where) }),
    ...(context?.where && options.caseSensitive === undefined &&
      { caseSensitive: context.caseSensitive }),
  };
}

function matchesPlanFilter(
  context: ScanTaskContext | undefined,
  first: ScanTaskContext | undefined,
  options: ScanOptions<object>,
): boolean {
  if (context === first) {
    return !context?.where || (
      (options.caseSensitive === undefined ||
        context.caseSensitive === options.caseSensitive) &&
      (!options.where || isDeepStrictEqual(context.where, options.where))
    );
  }
  // All files share a case mode and a metadata filter, even when the caller
  // relies entirely on the plan for filtering.
  return context?.metadataFilter === first?.metadataFilter &&
    (!context?.where || context.caseSensitive === first?.caseSensitive) &&
    isDeepStrictEqual(context?.where, first?.where);
}

export function assertScanTaskContext(
  tasks: readonly FileScanTask[],
  metadata: TableMetadata,
  snapshot: Snapshot | undefined,
  options: ScanOptions<object>,
): void {
  const first = tasks[0]?.scanContext ?? emptyPlans.get(tasks);
  const seen = new Set<ScanTaskContext | undefined>();
  let schemaId: number | undefined;
  const check = (context?: ScanTaskContext) => {
    if (seen.has(context)) {
      return;
    }
    seen.add(context);
    if (!matchesPlanFilter(context, first, options)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Scan tasks were planned with a different filter',
      );
    }
    if (!context) {
      return;
    }
    if (
      context.tableUuid !== metadata['table-uuid'] ||
      context.tableLocation !== metadata.location ||
      context.metadataUpdatedAt !== metadata['last-updated-ms'] ||
      context.currentSchemaId !== metadata['current-schema-id'] ||
      context.lastSequenceNumber !== metadata['last-sequence-number']
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Scan tasks were planned against different table metadata',
      );
    }
    if (context.snapshotId !== (snapshot?.['snapshot-id'] ?? null)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Scan tasks were planned for a different snapshot',
      );
    }
    schemaId ??= (snapshot
      ? scanSchema(metadata, snapshot, options)
      : schemaFor(metadata))['schema-id'];
    if (context.schemaId !== schemaId) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Scan tasks were planned against a different schema',
      );
    }
  };
  if (!tasks.length) {
    check(first);
  }
  for (const task of tasks) {
    check(task.scanContext);
  }
}
