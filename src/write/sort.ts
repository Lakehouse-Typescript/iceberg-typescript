import { INT_MAX } from '../metadata/schema/values.js';
import type { Row } from '../rows/index.js';
import { IcebergError } from '../errors.js';
import type { DataFileBatch } from './data-files/appender.js';
import { valueForWrite } from '../metadata/schema/field-values.js';
import { fieldPath } from '../metadata/schema/fields.js';
import { singleTransformSource } from '../metadata/index.js';
import type { Schema, SortOrder } from '../metadata/index.js';
import { compareValues } from '../metrics/bounds-values.js';
import { bindRuntimeTransform, tryBindRuntimeTransform }
  from '../partition/runtime-transform.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import { applyTransform, isKnownTransform, transformType, uuidBytes }
  from '../values/index.js';

type SortKey = readonly unknown[];
type SortComparator = (left: unknown, right: unknown) => number;

function compareUuidSortValues(left: unknown, right: unknown): number {
  const a = uuidBytes(left);
  const b = uuidBytes(right);
  // Java compares the UUID's two signed long values in order.
  for (const offset of [0, 8]) {
    const leftBits = a.readBigInt64BE(offset);
    const rightBits = b.readBigInt64BE(offset);
    if (leftBits !== rightBits) {
      return leftBits < rightBits ? -1 : 1;
    }
  }
  return 0;
}

export function rowOrdering(
  schema: Schema,
  order: SortOrder,
  resolve?: TransformResolver,
  allowUnsorted = false,
) {
  if (
    !Number.isInteger(order['order-id']) ||
    order['order-id'] < 0 ||
    order['order-id'] > INT_MAX ||
    (order['order-id'] === 0) !== (order.fields.length === 0)
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Iceberg sort order');
  }
  if (!order.fields.length) {
    return;
  }
  const fields: { key: (row: Row) => unknown; compare: SortComparator }[] = [];
  const bind = allowUnsorted ? tryBindRuntimeTransform : bindRuntimeTransform;
  for (const field of order.fields) {
    if (
      (field.direction !== 'asc' && field.direction !== 'desc') ||
      (field['null-order'] !== 'nulls-first' &&
        field['null-order'] !== 'nulls-last')
    ) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid sort field');
    }
    const { transform } = field;
    const binding = isKnownTransform(transform)
      ? bindBuiltInSort(schema, field)
      : bind(schema, field, resolve);
    if (!binding) {
      return;
    }
    const compare = binding.type === 'uuid'
      ? compareUuidSortValues
      : (left: unknown, right: unknown) =>
          compareValues(binding.type, left, right);
    fields.push({
      key: (row: Row): unknown => binding.read(row, valueForWrite),
      compare(left: unknown, right: unknown): number {
        if (left == null || right == null) {
          if (left == null && right == null) {
            return 0;
          }
          return (left == null) === (field['null-order'] === 'nulls-first')
            ? -1
            : 1;
        }
        return (field.direction === 'asc' ? 1 : -1) * compare(left, right);
      },
    });
  }
  return {
    key: (row: Row): SortKey => fields.map((field) => field.key(row)),
    compare(a: SortKey, b: SortKey): number {
      for (const [i, field] of fields.entries()) {
        const comparison = field.compare(a[i], b[i]);
        if (comparison !== 0) {
          return comparison;
        }
      }
      return 0;
    },
  };
}

function bindBuiltInSort(schema: Schema, field: SortOrder['fields'][number]) {
  const sourceId = singleTransformSource(field);
  const path = fieldPath(schema.fields, sourceId);
  const type = path?.at(-1)?.type;
  if (!path || typeof type !== 'string') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid sort field for source ID ${sourceId}`,
    );
  }
  return {
    type: transformType(field.transform, type),
    read: (row: Row, readSource: typeof valueForWrite) =>
      applyTransform(field.transform, type, readSource(row, path)),
  };
}

type RowOrdering = NonNullable<ReturnType<typeof rowOrdering>>;

export interface FileSortOrder {
  order: SortOrder;
  ordering: RowOrdering;
}

export function sortRows(rows: Row[], { key, compare }: RowOrdering): Row[] {
  return rows
    .map((row) => ({ row, keys: key(row) }))
    .sort((a, b) => compare(a.keys, b.keys))
    .map((item) => item.row);
}

export function verifySortedRows(
  rows: DataFileBatch,
  { key, compare }: RowOrdering,
  previous?: SortKey,
): SortKey | undefined {
  if (!Array.isArray(rows)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Sort order verification requires records',
    );
  }
  for (const row of rows) {
    const next = key(row);
    if (previous && compare(previous, next) > 0) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Input rows do not follow the table sort order',
      );
    }
    previous = next;
  }
  return previous;
}
