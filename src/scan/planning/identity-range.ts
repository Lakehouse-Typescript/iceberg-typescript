import { directTerms, integerComparison, isPlainPredicate, ownPredicateValue }
  from '../../predicate/expression/plain-predicate.js';
import { columnPath } from '../../metadata/schema/fields.js';
import { intBound, integerBoundsExclude }
  from '../../metrics/integer-bounds.js';
import type { PartitionSpec, Schema, TableMetadata }
  from '../../metadata/index.js';
import type { manifestFilters } from './manifest-filters.js';
import type { FileScanTask, PlanOptions } from './plan-types.js';

function halfOpenRange(where: unknown) {
  if (integerComparison(where) && where.op === 'eq' &&
      (where.value | 0) === where.value) {
    return { name: where.column, lower: where.value, upper: where.value + 1 };
  }
  if (!isPlainPredicate(where) || ownPredicateValue(where, 'op') !== 'and') {
    return;
  }
  const terms = ownPredicateValue(where, 'predicates');
  if (!directTerms(terms)) {
    return;
  }
  const lower = terms[0].op === 'gte' ? terms[0] : terms[1];
  const upper = lower === terms[0] ? terms[1] : terms[0];
  if (lower.op === 'gte' && upper.op === 'lt' &&
      lower.column === upper.column && (lower.value | 0) === lower.value &&
      (upper.value | 0) === upper.value) {
    return { name: lower.column, lower: lower.value, upper: upper.value };
  }
}

/** An identity partition fixes the value for every row in its data file. */
export function planIdentityRange(
  metadata: TableMetadata,
  schema: Schema,
  specs: readonly PartitionSpec[],
  options: PlanOptions,
  changed: () => ReadonlySet<number>,
) {
  const { where, caseSensitive = true, functions } = options;
  const version = metadata['format-version'];
  if ((version !== 2 && version !== 3) || functions ||
      metadata['stats-fields']?.length || typeof caseSensitive !== 'boolean') {
    return;
  }
  const range = halfOpenRange(where);
  if (!range) {
    return;
  }
  const { name, lower, upper } = range;
  const path = columnPath(schema.fields, name, caseSensitive);
  const field = path?.[0];
  if (path?.length !== 1 || field?.type !== 'int' || changed().has(field.id) ||
      !specs.length || !specs.every(({ fields }) => fields.length === 1 &&
        fields[0]?.transform === 'identity' &&
        fields[0]['source-id'] === field.id
      )) {
    return;
  }
  const names = new Map(specs.map((spec) => [spec['spec-id'],
    spec.fields[0]?.name]));
  function matches(value: unknown): boolean | undefined {
    if (value === null) {
      return false;
    }
    if (typeof value === 'number' && (value | 0) === value) {
      return value >= lower && value < upper;
    }
  }
  const pruning: ReturnType<typeof manifestFilters> = {
    fieldIds: undefined,
    fileRange: undefined,
    leaf: () => true,
    file(file, spec) {
      const part = names.get(spec['spec-id']);
      return part === undefined || matches(file.partition[part]) !== false;
    },
    manifest(manifest) {
      const summary = manifest.partitions?.length === 1
        ? manifest.partitions[0] : undefined;
      if (!summary) {
        return true;
      }
      const { lowerBound, upperBound, containsNull } = summary;
      if (lowerBound === null && upperBound === null) {
        return summary.boundsOmitted === true || !containsNull;
      }
      if (lowerBound?.byteLength !== 4 || upperBound?.byteLength !== 4) {
        return true;
      }
      return !integerBoundsExclude(
        intBound(lowerBound), intBound(upperBound), range,
      );
    },
  };
  return {
    pruning,
    residual(task: Pick<FileScanTask, 'specId' | 'file'>) {
      const name = names.get(task.specId);
      if (name === undefined || matches(task.file.partition[name]) !== true) {
        return where;
      }
    },
  };
}
