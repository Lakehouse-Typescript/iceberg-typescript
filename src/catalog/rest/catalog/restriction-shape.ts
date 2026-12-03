import { isRecord } from '../../../metadata/schema/values.js';
import { catalogError } from '../../errors.js';
import type { RestTableResponse } from '../types.js';

export const rowFilter = 'required-row-filter';
export const projections = 'required-column-projections';

export function assertNoReadRestrictions(table: RestTableResponse): void {
  if (table.readRestrictions !== undefined) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'The table requires server-defined read restrictions',
    );
  }
}

export function emptyReadRestrictions(rule: unknown): boolean {
  if (rule === undefined) {
    return true;
  }
  if (!isRecord(rule)) {
    return false;
  }
  if (
    Object.keys(rule).some((key) => key !== rowFilter && key !== projections)
  ) {
    return false;
  }
  const columns = rule[projections];
  const filter = rule[rowFilter];
  const alwaysTrue =
    filter === true ||
    (isRecord(filter) &&
      Object.keys(filter).length === 1 &&
      filter.type === 'true');
  return (
    (columns === undefined ||
      (Array.isArray(columns) && columns.length === 0)) &&
    (filter == null || alwaysTrue)
  );
}
