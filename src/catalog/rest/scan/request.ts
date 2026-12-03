import { catalogError } from '../../errors.js';
import { wireColumnName } from '../../../expression-json/encode.js';
import { projectionPath } from '../../../metadata/schema/fields.js';
import { string, type Schema } from '../../../metadata/index.js';
import { bindScanPredicate } from '../../../predicate/index.js';
import { scanLimit } from '../../../scan/planning/options.js';
import { wirePredicate } from './predicate.js';
import type { RestAppendRange, RestScanOptions } from './types.js';

export function scanRequest(
  schema: Schema,
  range: { 'snapshot-id': bigint } | RestAppendRange,
  options: RestScanOptions,
  useSnapshotSchema: boolean,
) {
  const { caseSensitive = true } = options;
  let promotesIntToFloat = false;
  if (options.where) {
    bindScanPredicate(
      schema,
      options.where,
      false,
      caseSensitive,
      options.functions,
      () => { promotesIntToFloat = true; },
    );
  }
  // A caller-supplied function can have different semantics from a catalog
  // implementation. Catalogs can also align mixed numeric types differently.
  const filter =
    options.where && !options.functions && !promotesIntToFloat
      ? wirePredicate(
          schema,
          options.where,
          false,
          options.predicateEncoding,
          caseSensitive,
        )
      : undefined;
  const limit = scanLimit(options.limit);
  const requestedRows = options.minRowsRequested === undefined
    ? undefined
    : scanLimit(options.minRowsRequested);
  const canHint =
    limit !== undefined &&
    !options.filter &&
    (!options.where || filter !== undefined);
  const minRowsRequested = requestedRows ?? (canHint ? limit : undefined);
  const names = options.columns?.map((column) => {
    const path = projectionPath(schema.fields, column, caseSensitive);
    if (!path) {
      throw catalogError(
        'INVALID_ARGUMENT',
        `Unknown scan column ${String(column)}`,
      );
    }
    return wireColumnName(schema, path, caseSensitive);
  });
  const select =
    names?.length && names.every((name) => name !== undefined)
      ? names
      : undefined;
  const statsFields = options.statsFields?.map((field) => {
    if (!string(field, 'scan statistics field').trim()) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Empty scan statistics field name',
      );
    }
    return field;
  });
  return {
    ...range,
    'use-snapshot-schema': useSnapshotSchema,
    'case-sensitive': caseSensitive,
    ...(filter === undefined ? {} : { filter }),
    ...(select === undefined ? {} : { select }),
    ...(minRowsRequested !== undefined && {
      'min-rows-requested': minRowsRequested,
    }),
    ...(statsFields !== undefined && { 'stats-fields': statsFields }),
  };
}
