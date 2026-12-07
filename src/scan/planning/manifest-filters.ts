import { types } from 'node:util';
import { requiredValue } from '../../required-value.js';
import { partitionTypeChange } from '../../table-evolution/partition-type.js';
import type { ContentFileDescriptor, ManifestFile }
  from '../../manifests/index.js';
import type { Field, PartitionSpec, Schema, TableMetadata }
  from '../../metadata/index.js';
import { bindDirectPlanningPredicate, bindPlanningPredicate }
  from '../../predicate/expression/binder.js';
import { isPlainPredicate, ownPredicateValue }
  from '../../predicate/expression/plain-predicate.js';
import type { BoundPredicate, IntegerRange, Predicate, PredicateMetrics }
  from '../../predicate/expression/types.js';
import type { statsFieldsForPruning }
  from '../../derived-file-metrics/pruning.js';
import { allowsPrimitivePromotion } from '../../values/index.js';
import { historicalSourceFields } from './scan-schema.js';
import type { PlanOptions } from './plan-types.js';

// One bound range per open table. The table owns its schemas, and each scan
// reads the current filter values.
const boundRanges = new WeakMap<
  TableMetadata,
  { schema: Schema; key: string; predicate: BoundPredicate }
>();
const arrayMap = Array.prototype.map;

function rangeKeyTerm(
  term: unknown,
): readonly [string, string, number] | undefined {
  if (!isPlainPredicate(term) || 'transform' in term) {
    return;
  }
  const op = ownPredicateValue(term, 'op');
  if (
    op !== 'eq' &&
    op !== 'gt' &&
    op !== 'gte' &&
    op !== 'lt' &&
    op !== 'lte'
  ) {
    return;
  }
  const column = ownPredicateValue(term, 'column');
  const value = ownPredicateValue(term, 'value');
  if (
    typeof column === 'string' &&
    typeof value === 'number' &&
    Number.isSafeInteger(value)
  ) {
    return [op, column, value];
  }
}

function scanRangeCacheKey(
  where: Predicate,
  { caseSensitive = true, functions, metricsReporter }: PlanOptions,
): string | undefined {
  if (typeof caseSensitive !== 'boolean' || functions || metricsReporter ||
      !isPlainPredicate(where)) {
    return;
  }
  if (ownPredicateValue(where, 'op') === 'and') {
    const terms = ownPredicateValue(where, 'predicates');
    if (
      types.isProxy(terms) ||
      !Array.isArray(terms) ||
      terms.length !== 2 ||
      Object.getPrototypeOf(terms) !== Array.prototype ||
      Object.hasOwn(terms, 'map') ||
      Object.hasOwn(terms, 'constructor') ||
      Array.prototype.map !== arrayMap
    ) {
      return;
    }
    const lower = rangeKeyTerm(ownPredicateValue(terms, '0'));
    const upper = rangeKeyTerm(ownPredicateValue(terms, '1'));
    if (lower && upper) {
      return JSON.stringify([caseSensitive, lower, upper]);
    }
    return;
  }
  const term = rangeKeyTerm(where);
  if (term) {
    return JSON.stringify([caseSensitive, term]);
  }
}

export function bindLocalScanRange(
  metadata: TableMetadata,
  schema: Schema,
  where: NonNullable<PlanOptions['where']>,
  options: PlanOptions,
): BoundPredicate | undefined {
  const key = scanRangeCacheKey(where, options);
  if (key === undefined) {
    return;
  }
  const cached = boundRanges.get(metadata);
  if (cached?.schema === schema && cached.key === key) {
    return cached.predicate;
  }
  const predicate = bindDirectPlanningPredicate(
    schema, where, options.caseSensitive ?? true,
  );
  if (predicate?.integerRange) {
    boundRanges.set(metadata, { schema, key, predicate });
  }
  return predicate;
}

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
  const cached = boundRanges.get(metadata);
  const predicate = cached?.schema === schema &&
      cached.key === scanRangeCacheKey(where, options)
    ? cached.predicate
    : await bindPlanningPredicate(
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
