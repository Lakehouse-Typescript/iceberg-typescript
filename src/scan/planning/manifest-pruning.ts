import type {
  TableMetadata,
  Schema,
} from '../../metadata/index.js';
import { isRecord } from '../../metadata/index.js';
import type {
  BoundPredicate,
  Predicate,
} from '../../predicate/index.js';
import { types } from 'node:util';
import type { FileIO } from '../../io/files/file-io.js';
import { isBuiltInLocalRead } from '../../io/local/file-io.js';
import { bindScanPredicate } from '../../predicate/index.js';
import { statsFieldsForPruning } from '../../derived-file-metrics/pruning.js';
import type { PlanOptions, ScanFunctionResolver } from './plan-types.js';
import { sourceTypeChangesForPlan } from './scan-schema.js';
import { manifestFilters } from './manifest-filters.js';

export {
  changedSourceTypes, scanSchema, sourceTypeChangesForPlan,
} from './scan-schema.js';

// One bound range per open table. The table owns its schemas, and each scan
// reads the current filter values.
const boundRanges = new WeakMap<
  TableMetadata,
  { schema: Schema; key: string; predicate: BoundPredicate }
>();
const arrayMap = Array.prototype.map;

function ownScanProperty(object: object, name: string): unknown {
  const descriptor = Object.getOwnPropertyDescriptor(object, name);
  return descriptor && Object.hasOwn(descriptor, 'value')
    ? descriptor.value
    : undefined;
}

function rangeKeyTerm(
  term: unknown,
): readonly [string, string, number] | undefined {
  if (types.isProxy(term) || !isRecord(term) || 'transform' in term) {
    return;
  }
  const op = ownScanProperty(term, 'op');
  if (
    op !== 'eq' &&
    op !== 'gt' &&
    op !== 'gte' &&
    op !== 'lt' &&
    op !== 'lte'
  ) {
    return;
  }
  const column = ownScanProperty(term, 'column');
  const value = ownScanProperty(term, 'value');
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
  caseSensitive: boolean,
): string | undefined {
  if (types.isProxy(where)) {
    return;
  }
  if (ownScanProperty(where, 'op') === 'and') {
    const terms = ownScanProperty(where, 'predicates');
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
    const lower = rangeKeyTerm(ownScanProperty(terms, '0'));
    const upper = rangeKeyTerm(ownScanProperty(terms, '1'));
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
  io: FileIO,
  metadata: TableMetadata,
  schema: Schema,
  options: PlanOptions,
): BoundPredicate | undefined {
  const { where, caseSensitive = true, functions } = options;
  if (
    !where ||
    typeof caseSensitive !== 'boolean' ||
    functions ||
    options.metricsReporter ||
    !isBuiltInLocalRead(io, io.read)
  ) {
    return;
  }
  // Accessors and proxies keep the ordinary binding path.
  const key = scanRangeCacheKey(where, caseSensitive);
  if (key === undefined) {
    return;
  }
  const cached = boundRanges.get(metadata);
  if (cached?.schema === schema && cached.key === key) {
    return cached.predicate;
  }
  const predicate = bindScanPredicate(schema, where, false, caseSensitive);
  if (predicate.integerRange) {
    boundRanges.set(metadata, { schema, key, predicate });
  }
  return predicate;
}

export function dataPruning(
  metadata: TableMetadata,
  schema: Schema,
  where?: Predicate,
  caseSensitive?: boolean,
  functions?: ScanFunctionResolver,
  sourceTypeChanges = sourceTypeChangesForPlan(metadata, schema),
) {
  const predicate = where
    ? bindScanPredicate(schema, where, false, caseSensitive, functions)
    : undefined;
  const changed = predicate ? sourceTypeChanges() : new Set<number>();
  const stats = predicate && statsFieldsForPruning(metadata, schema, changed);
  return manifestFilters(metadata, schema, predicate, changed, stats);
}
