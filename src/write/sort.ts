import { INT_MAX } from '../metadata/schema/values.js';
import type { Row } from '../rows/index.js';
import { IcebergError } from '../errors.js';
import type { DataFileBatch } from './data-files/appender.js';
import { valueForWrite } from '../metadata/schema/field-values.js';
import { fieldPath } from '../metadata/schema/fields.js';
import { decimalParts, singleTransformSource } from '../metadata/index.js';
import type { Schema, SortOrder } from '../metadata/index.js';
import { compareIntegers, compareValues } from '../metrics/bounds-values.js';
import { bindRuntimeTransform, tryBindRuntimeTransform }
  from '../partition/runtime-transform.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import {
  applyTransform, decimalValue, floorDivide, partitionParameter, transformType,
  uuidBytes,
} from '../values/index.js';
import { bindDateTransform } from '../values/temporal.js';

type SortKey = readonly unknown[];
type SortComparator = (left: unknown, right: unknown) => number;

function uuidSortKey(value: unknown): Buffer {
  // Flip the sign bit of each big-endian half in our private copy. Unsigned
  // byte comparison then matches Java's pair of signed long comparisons.
  const bytes = uuidBytes(value);
  bytes[0] = bytes.readUInt8(0) ^ 0x80;
  bytes[8] = bytes.readUInt8(8) ^ 0x80;
  return bytes;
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
    const parameter = partitionParameter(transform);
    const binding = parameter
      ? bindBuiltInSort(schema, field)
      : bind(schema, field, resolve);
    if (!binding) {
      return;
    }
    const { type } = binding;
    let prepare: ((value: unknown) => unknown) | undefined;
    let compare: SortComparator;
    if (type === 'uuid') {
      prepare = uuidSortKey;
      compare = (a, b) => compareValues('binary', a, b);
    } else if (decimalParts(type)) {
      if (parameter?.kind === 'truncate') {
        // The floor can exceed the source precision. Its quotient preserves
        // both order and ties without converting the result back to decimal.
        const width = BigInt(parameter.width);
        prepare = (value) => floorDivide(decimalValue(type, value), width);
      } else {
        prepare = (value) => decimalValue(type, value);
      }
      compare = (a, b) => compareIntegers(type, a, b);
    } else {
      compare = (a, b) => compareValues(type, a, b);
    }
    fields.push({
      key(row: Row): unknown {
        const value = binding.read(row, valueForWrite);
        return prepare && value != null ? prepare(value) : value;
      },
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
      let i = 0;
      for (const field of fields) {
        const comparison = field.compare(a[i], b[i]);
        if (comparison !== 0) {
          return comparison;
        }
        i++;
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
  const resultType = transformType(field.transform, type);
  const dateTransform = bindDateTransform(field.transform, type);
  // UUID and decimal key preparation validates the original source value.
  const direct = field.transform !== 'void' &&
    (resultType === 'uuid' || decimalParts(resultType) !== undefined);
  return {
    type: resultType,
    read(row: Row, readSource: typeof valueForWrite) {
      const value = readSource(row, path);
      if (dateTransform) {
        return dateTransform(value);
      }
      return direct ? value : applyTransform(field.transform, type, value);
    },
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
