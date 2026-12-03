import { types } from 'node:util';
import { isPlainPredicate, ownPredicateValue }
  from '../../predicate/expression/plain-predicate.js';
import { columnPath } from '../../metadata/schema/fields.js';
import type { PartitionSpec, Schema, TableMetadata }
  from '../../metadata/index.js';
import type { manifestFilters } from './manifest-filters.js';
import type { FileScanTask, PlanOptions } from './plan-types.js';

const arrayMap = Array.prototype.map;

function comparison(value: unknown, op: 'gte' | 'lt' | 'eq') {
  if (isPlainPredicate(value) && ownPredicateValue(value, 'op') === op &&
      !('transform' in value)) {
    const name = ownPredicateValue(value, 'column');
    const limit = ownPredicateValue(value, 'value');
    if (typeof name === 'string' && typeof limit === 'number' &&
        (limit | 0) === limit) {
      return { name, limit };
    }
  }
}

function halfOpenRange(where: unknown) {
  const point = comparison(where, 'eq');
  if (point) {
    return { name: point.name, lower: point.limit, upper: point.limit + 1 };
  }
  if (!isPlainPredicate(where) || ownPredicateValue(where, 'op') !== 'and') {
    return;
  }
  const terms = ownPredicateValue(where, 'predicates');
  if (!Array.isArray(terms) || types.isProxy(terms) || terms.length !== 2 ||
      Object.getPrototypeOf(terms) !== Array.prototype ||
      Object.hasOwn(terms, 'map') || Object.hasOwn(terms, 'constructor') ||
      Array.prototype.map !== arrayMap) {
    return;
  }
  const left = ownPredicateValue(terms, '0');
  const right = ownPredicateValue(terms, '1');
  const lower = comparison(left, 'gte') ?? comparison(right, 'gte');
  const upper = comparison(right, 'lt') ?? comparison(left, 'lt');
  if (lower && upper && lower.name === upper.name) {
    return { name: lower.name, lower: lower.limit, upper: upper.limit };
  }
}

function intBound(bytes: Uint8Array): number {
  return new DataView(bytes.buffer, bytes.byteOffset, 4).getInt32(0, true);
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
      const minimum = intBound(lowerBound);
      const maximum = intBound(upperBound);
      return minimum > maximum || (minimum < upper && maximum >= lower);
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
