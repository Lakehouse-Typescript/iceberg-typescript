import { requiredValue } from '../../required-value.js';
import { partitionTypeChange } from '../../table-evolution/partition-type.js';
import type { ContentFileDescriptor, ManifestFile }
  from '../../manifests/index.js';
import type { Field, PartitionSpec, Schema, TableMetadata }
  from '../../metadata/index.js';
import { bindPlanningPredicate } from '../../predicate/expression/binder.js';
import type { BoundPredicate, IntegerRange, PredicateMetrics }
  from '../../predicate/expression/types.js';
import type { statsFieldsForPruning }
  from '../../derived-file-metrics/pruning.js';
import { allowsPrimitivePromotion } from '../../values/index.js';
import { historicalSourceFields } from './scan-schema.js';
import type { PlanOptions } from './plan-types.js';

function partitionPromotionCheck(metadata: TableMetadata, schema: Schema) {
  let historical: Map<number, Field[]> | undefined;
  return (target: Field, transform: string, specId: number): boolean => {
    if (typeof target.type !== 'string') {
      return false;
    }
    historical ??= Map.groupBy(
      historicalSourceFields(metadata, schema), ({ id }) => id,
    );
    const type = target.type;
    return historical.get(target.id)?.every((source) =>
      typeof source.type === 'string' &&
      allowsPrimitivePromotion(source.type, type, metadata['format-version']) &&
      partitionTypeChange(source, target, transform, specId) === undefined
    ) ?? false;
  };
}

export function manifestFilters(
  metadata: TableMetadata,
  schema: Schema,
  predicate: BoundPredicate | undefined,
  changed: ReadonlySet<number>,
  stats: ReturnType<typeof statsFieldsForPruning>,
) {
  const canProject = changed.size
    ? partitionPromotionCheck(metadata, schema)
    : undefined;
  const range = predicate?.integerRange;
  const fileRange =
    !stats && range && !changed.has(range.id) ? range : undefined;
  const filters = new Map<
    number,
    ReturnType<NonNullable<typeof predicate>['project']>
  >();
  const filterFor = (spec: PartitionSpec) => {
    if (!predicate) {
      return;
    }
    const id = spec['spec-id'];
    const cached = filters.get(id);
    if (cached) {
      return cached;
    }
    const filter = predicate.project(spec, changed, false, canProject);
    filters.set(id, filter);
    return filter;
  };
  return {
    fieldIds: predicate?.fieldIds,
    fileRange,
    leaf(bounds: PredicateMetrics): boolean {
      try {
        return predicate?.mightMatch(bounds) ?? true;
      } catch {
        // Historical or unsupported bound types cannot prove the leaf is
        // unneeded.
        return true;
      }
    },
    manifest(manifest: ManifestFile, spec: PartitionSpec): boolean {
      return (
        manifest.partitions?.length !== spec.fields.length ||
        (filterFor(spec)?.(manifest.partitions) ?? true)
      );
    },
    file(file: ContentFileDescriptor, spec: PartitionSpec): boolean {
      if ((filterFor(spec)?.(file.partition) ?? true) === false) {
        return false;
      }
      if (fileRange && outsideIntegerRange(file, fileRange)) {
        return false;
      }
      return (
        predicate?.mightMatch(
          stats
            ? { ...file, statsFieldId: stats(file, spec['spec-id']) }
            : file,
        ) ?? true
      );
    },
  };
}

export async function filtersForPlanningPredicate(
  metadata: TableMetadata,
  schema: Schema,
  where: NonNullable<PlanOptions['where']>,
  options: PlanOptions,
  sourceTypeChanges: () => ReadonlySet<number>,
): Promise<ReturnType<typeof manifestFilters>> {
  const predicate = await bindPlanningPredicate(
    schema, where, options.caseSensitive, options.functions,
  );
  const changed = sourceTypeChanges();
  const stats = metadata['stats-fields']?.length
    ? (await import('../../derived-file-metrics/pruning.js'))
        .statsFieldsForPruning(metadata, schema, changed)
    : undefined;
  return manifestFilters(metadata, schema, predicate, changed, stats);
}

function outsideIntegerRange(
  file: PredicateMetrics, { id, lower, upper }: IntegerRange,
): boolean {
  const minimum = file.lowerBounds?.get(id);
  const maximum = file.upperBounds?.get(id);
  if (
    file.tightStats === false ||
    (minimum && minimum.byteLength !== 4) ||
    (maximum && maximum.byteLength !== 4)
  ) {
    return false;
  }
  return (minimum !== undefined && intBound(minimum) >= upper) ||
    (maximum !== undefined && intBound(maximum) < lower);
}

function intBound(bytes: Uint8Array): number {
  return (
    requiredValue(bytes[0], 'integer bound byte 0') |
    (requiredValue(bytes[1], 'integer bound byte 1') << 8) |
    (requiredValue(bytes[2], 'integer bound byte 2') << 16) |
    (requiredValue(bytes[3], 'integer bound byte 3') << 24)
  );
}
