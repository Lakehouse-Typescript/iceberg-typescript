import {
  compareValues, encodeSingleValue,
} from '../../metrics/bounds-values.js';
import type { ColumnMetrics } from '../../metrics/index.js';
import {
  parquetColumnSizes,
  parquetRowGroupOffsets,
} from '../layout.js';
import { parquetSchema } from '../schema.js';
import type {
  ColumnMetaData,
  FileMetaData,
  SchemaElement,
  SchemaTree,
} from '../types.js';

export type WrittenParquetMetadata = Pick<
  FileMetaData,
  'schema' | 'row_groups' | 'num_rows'
>;

type WrittenMetricsType = 'int' | 'long' | 'string' | 'binary';
type WrittenBound = number | bigint | Uint8Array;

function writtenBound(
  type: WrittenMetricsType,
  value: unknown,
): WrittenBound | undefined {
  if (type === 'int') {
    return typeof value === 'number' ? value : undefined;
  }
  if (type === 'long') {
    return typeof value === 'bigint' ? value : undefined;
  }
  if (value instanceof Uint8Array) {
    return value;
  }
  if (type === 'string' && typeof value === 'string') {
    return Buffer.from(value);
  }
}

interface WrittenColumnMetrics {
  id: number;
  type: WrittenMetricsType;
  groups: number;
  rows: bigint;
  nulls: bigint;
  lower?: WrittenBound;
  upper?: WrittenBound;
}

function writtenMetricsType(
  element: SchemaElement,
): WrittenMetricsType | undefined {
  if (
    element.type === 'BYTE_ARRAY' &&
    element.logical_type?.type === 'STRING'
  ) {
    return 'string';
  }
  if (element.logical_type || element.converted_type) {
    return;
  }
  switch (element.type) {
    case 'INT32':
      return 'int';
    case 'INT64':
      return 'long';
    case 'BYTE_ARRAY':
      return 'binary';
  }
}

function mergeWrittenBounds(
  field: WrittenColumnMetrics,
  stats: ColumnMetaData['statistics'],
): boolean {
  if (
    stats?.is_min_value_exact === false ||
    stats?.is_max_value_exact === false
  ) {
    return false;
  }
  const min = writtenBound(field.type, stats?.min_value);
  const max = writtenBound(field.type, stats?.max_value);
  if (min === undefined || max === undefined) {
    return false;
  }
  const order = field.type === 'string' ? 'binary' : field.type;
  if (compareValues(order, min, max) > 0) {
    return false;
  }
  if (
    field.lower === undefined ||
    compareValues(order, min, field.lower) < 0
  ) {
    field.lower = min;
  }
  if (
    field.upper === undefined ||
    compareValues(order, max, field.upper) > 0
  ) {
    field.upper = max;
  }
  return true;
}

function addWrittenGroupMetrics(
  field: WrittenColumnMetrics,
  column: ColumnMetaData,
  rowCount: bigint,
): void {
  const stats = column.statistics;
  const nulls = stats?.null_count;
  if (typeof nulls !== 'bigint' || nulls < 0n || nulls > rowCount) {
    return;
  }
  if (nulls < rowCount && !mergeWrittenBounds(field, stats)) {
    return;
  }
  field.groups++;
  field.rows += rowCount;
  field.nulls += nulls;
}

function serializeWrittenBound(
  type: WrittenMetricsType,
  value: WrittenBound | undefined,
): Uint8Array | null {
  if (value === undefined) {
    return null;
  }
  return value instanceof Uint8Array ? value : encodeSingleValue(type, value);
}

export function parquetWriterMetrics(
  metadata: WrittenParquetMetadata,
  tree: SchemaTree,
): ReadonlyMap<number, ColumnMetrics> {
  const columns = new Map<string, WrittenColumnMetrics>();
  const metrics = new Map<number, ColumnMetrics>();
  for (const { element, children } of tree.children) {
    if (
      children.length ||
      element.field_id === undefined ||
      element.repetition_type === 'REPEATED'
    ) {
      continue;
    }
    const type = writtenMetricsType(element);
    if (type) {
      columns.set(element.name, {
        id: element.field_id,
        type,
        groups: 0,
        rows: 0n,
        nulls: 0n,
      });
    }
  }
  if (!columns.size) {
    return metrics;
  }
  for (const group of metadata.row_groups) {
    for (const { meta_data: column } of group.columns) {
      if (
        !column ||
        column.path_in_schema.length !== 1 ||
        column.num_values !== group.num_rows
      ) {
        continue;
      }
      const [name] = column.path_in_schema;
      const field = name === undefined ? undefined : columns.get(name);
      if (field) {
        addWrittenGroupMetrics(field, column, group.num_rows);
      }
    }
  }
  for (const field of columns.values()) {
    if (
      field.groups !== metadata.row_groups.length ||
      field.rows !== metadata.num_rows
    ) {
      continue;
    }
    metrics.set(field.id, {
      nulls: field.nulls,
      nans: 0n,
      lower: serializeWrittenBound(field.type, field.lower),
      upper: serializeWrittenBound(field.type, field.upper),
    });
  }
  return metrics;
}

export function parquetFileLayout(
  metadata: WrittenParquetMetadata,
  includeMetrics = false,
): {
  splitOffsets: bigint[];
  columnSizes: Map<number, bigint>;
  columnMetrics?: ReadonlyMap<number, ColumnMetrics>;
} {
  const tree = parquetSchema(metadata);
  return {
    splitOffsets: parquetRowGroupOffsets(metadata),
    columnSizes: parquetColumnSizes(metadata, tree),
    // Iceberg truncates these bounds independently of Parquet's serialized
    // footer.
    ...(includeMetrics && {
      columnMetrics: parquetWriterMetrics(metadata, tree),
    }),
  };
}
