import type { TableMetadata, Schema } from '../../metadata/index.js';
import type { Predicate } from '../../predicate/index.js';
import { bindScanPredicate } from '../../predicate/index.js';
import { statsFieldsForPruning } from '../../derived-file-metrics/pruning.js';
import type { ScanFunctionResolver } from './plan-types.js';
import { sourceTypeChangesForPlan } from './scan-schema.js';
import { manifestFilters } from './manifest-filters.js';

export {
  changedSourceTypes, scanSchema, sourceTypeChangesForPlan,
} from './scan-schema.js';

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
