import { IcebergError } from '../../../errors.js';
import type { Schema } from '../../../metadata/index.js';
import { fieldPath, includePath } from '../../../metadata/schema/fields.js';
import { bindScanPredicate } from '../../../predicate/index.js';
import type { RowBatchSelector } from '../../../rows/batches.js';
import { projectedFields, projectRow } from '../../../scan/projection.js';
import type { ParquetFileReadOptions } from './decode.js';

/** Bind by field ID, including renamed and missing fields. */
export function planParquetSelection(
  schema: Schema,
  options: ParquetFileReadOptions,
): { schema: Schema; select?: RowBatchSelector } {
  const { where, columns } = options;
  if (
    options.resolveSchema || options.parquetPruning || options.parquetFilter ||
    options.parquetDecimalFields || options.parquetVariantProjection
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Cannot combine where or columns with custom Parquet projection hooks',
    );
  }

  const output = projectedFields(schema, columns);
  if (where === undefined) {
    return { schema: { ...schema, fields: output } };
  }
  const predicate = bindScanPredicate(schema, where);
  let fields = output;
  if (columns) {
    for (const id of predicate.fieldIds) {
      const path = fieldPath(schema.fields, id);
      if (path) {
        fields = includePath(fields, path);
      }
    }
  }

  // Statistics can rule out whole groups or pages. A surviving page may
  // still contain nonmatching rows, so always evaluate its individual rows.
  // A prefix read can otherwise fetch pages before we know they are needed.
  options.parquetFooterWindow ??= 8;
  options.parquetPruning = {
    fieldIds: predicate.fieldIds,
    bloomFieldIds: new Set(predicate.bloomFields?.()),
    ...(predicate.variantFields && { variantFields: predicate.variantFields }),
    mightMatch: (metrics) => predicate.mightMatch(metrics),
    onSkip() {},
  };
  return {
    schema: { ...schema, fields },
    select(row) {
      if (predicate.evaluate(row) === true) {
        return fields === output ? row : projectRow(row, output);
      }
    },
  };
}
