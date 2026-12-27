import type { Schema } from '../../metadata/index.js';
import { fieldPath } from '../../metadata/schema/fields.js';
import type { BoundPredicate } from '../../predicate/index.js';
import type { ScanOptions } from '../../scan/planning/options.js';

/** Read whole top-level values for predicates evaluated after the scan. */
export function predicateColumns(
  schema: Schema,
  predicate: BoundPredicate,
  updated: readonly string[] = [],
): Pick<ScanOptions, 'columns'> {
  const names = new Set(updated);
  for (const id of predicate.fieldIds) {
    const field = fieldPath(schema.fields, id)?.[0];
    if (!field) {
      return {};
    }
    names.add(field.name);
  }
  // A name containing a dot is still a single path component.
  return names.size === schema.fields.length
    ? {}
    : { columns: [...names].map((name) => [name]) };
}
