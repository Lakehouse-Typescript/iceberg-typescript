import type { ColumnReference } from '../metadata/schema/fields.js';
import { clonePredicate } from '../predicate/clone.js';
import { assertScanPredicateDepth } from './predicate-depth.js';
import type { PlanOptions } from './planning/plan-types.js';

/** Capture the selection before loading a planner or starting deferred I/O. */
export function copyScanOptions<
  Options extends PlanOptions & {
    columns?: readonly ColumnReference[];
    identifierColumns?: readonly ColumnReference[];
  },
>(
  options: Options,
  resolve?: (reference: ColumnReference) => ColumnReference,
): Options {
  function copyColumn(column: ColumnReference): ColumnReference {
    const path = typeof column === 'string' ? column : [...column];
    return resolve ? resolve(path) : path;
  }
  const copy = { ...options };
  if (copy.columns) {
    copy.columns = copy.columns.map(copyColumn);
  }
  if (copy.statsFields) {
    copy.statsFields = copy.statsFields.map(copyColumn);
  }
  if (copy.identifierColumns) {
    copy.identifierColumns = copy.identifierColumns.map(copyColumn);
  }
  if (copy.readLimits) {
    copy.readLimits = { ...copy.readLimits };
  }
  if (copy.asOf instanceof Date) {
    copy.asOf = new Date(copy.asOf);
  }
  if (copy.where !== undefined) {
    assertScanPredicateDepth(copy.where);
    copy.where = clonePredicate(copy.where, resolve);
  }
  return copy;
}
