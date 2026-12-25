import { METRICS_DEFAULT } from '../table/properties.js';
import type { WriteFormat } from '../io/files/formats.js';
import { parquetColumnStatisticsEnabled }
  from '../metadata/schema/column-properties.js';
import { valueForWrite } from '../metadata/schema/field-values.js';
import { INT_MAX, string } from '../metadata/schema/values.js';
import { fileFields } from '../values/file-value.js';
import { geospatialType } from '../geospatial/index.js';
import type { ContentFileDescriptor } from '../manifests/index.js';
import type {
  Field,
  PartitionSpec,
  Primitive,
  Schema,
  SortOrder,
} from '../metadata/index.js';
import { FlatParquetRows } from '../parquet/write/column/flat-rows.js';
import { binary, signedBytes } from '../values/index.js';
import { utf8Length } from '../values/utf8-length.js';
import { variantBytes } from '../variant/value.js';
import { variantBoundsSummary } from '../variant/bounds.js';
import type { Row } from '../rows/index.js';
import { isFloatingBound } from './bounds-values.js';
import {
  valueSummary,
  type ColumnMetrics,
  type ColumnSummary,
} from './summary.js';
import {
  defaultMetrics,
  parseMetricsMode,
  truncateBound,
  type MetricsMode,
} from './truncation.js';

type FileMetrics = Pick<
  ContentFileDescriptor,
  | 'columnSizes'
  | 'valueCounts'
  | 'nullCounts'
  | 'nanCounts'
  | 'lowerBounds'
  | 'upperBounds'
  | 'totalBytes'
>;
const modeProperty = METRICS_DEFAULT;
const columnProperty = 'write.metadata.metrics.column.';
const limitProperty = 'write.metadata.metrics.max-inferred-column-defaults';

type MetricsPath = [Field, ...Field[]];
interface MetricsColumn {
  id: number;
  type: Primitive;
  path: MetricsPath;
  repeated: boolean;
}

export function metricsColumns(schema: Schema): MetricsColumn[] {
  const columns: MetricsColumn[] = [];
  const visit = (
    fields: Field[],
    parents: MetricsPath | undefined,
    repeated: boolean,
  ): void => {
    for (const field of fields) {
      if (typeof field.type !== 'string' || field.type === 'file') {
        continue;
      }
      const path: MetricsPath = parents ? [...parents, field] : [field];
      columns.push({ id: field.id, type: field.type, path, repeated });
    }
    for (const field of fields) {
      const type = field.type;
      const path: MetricsPath = parents ? [...parents, field] : [field];
      if (type === 'file') {
        visit(fileFields(field.id), path, repeated);
        continue;
      }
      if (typeof type === 'string') {
        continue;
      }
      switch (type.type) {
        case 'struct':
          visit(type.fields, path, repeated);
          break;
        case 'list':
          visit(
            [
              {
                id: type['element-id'],
                name: 'element',
                type: type.element,
                required: type['element-required'],
              },
            ],
            path,
            true,
          );
          break;
        case 'map':
          visit(
            [
              {
                id: type['key-id'],
                name: 'key',
                type: type.key,
                required: true,
              },
              {
                id: type['value-id'],
                name: 'value',
                type: type.value,
                required: type['value-required'],
              },
            ],
            path,
            true,
          );
          break;
      }
    }
  };
  visit(schema.fields, undefined, false);
  return columns;
}

interface FileMetricsOptions {
  fieldIds?: ReadonlySet<number>;
  format?: WriteFormat;
  spec?: PartitionSpec;
  measureBytes?: boolean;
}

function orderedSourceIds(
  fields?: readonly { transform: string; 'source-id'?: number }[],
): Set<number> {
  const ids = new Set<number>();
  for (const field of fields ?? []) {
    const id = field['source-id'];
    if (
      id !== undefined &&
      /^(identity|year|month|day|hour|truncate\[\d+\])$/.test(field.transform)
    ) {
      ids.add(id);
    }
  }
  return ids;
}

function fileMetricsPlan(
  schema: Schema,
  properties: Readonly<Record<string, string>>,
  order?: SortOrder,
  { fieldIds, format, spec, measureBytes }: FileMetricsOptions = {},
) {
  const configured = properties[modeProperty];
  const limitText = properties[limitProperty] ?? '100';
  const parsedLimit = Number(limitText);
  const limit =
    /^\+?\d+$/.test(limitText) && parsedLimit <= INT_MAX ? parsedLimit : 100;
  const columns = metricsColumns(schema);
  const wide = configured === undefined && columns.length > limit;
  let defaultMode: MetricsMode;
  if (configured === undefined) {
    if (wide) {
      defaultMode = 'none';
    } else {
      defaultMode = defaultMetrics;
    }
  } else {
    defaultMode = parseMetricsMode(configured, defaultMetrics);
  }
  const sortedDefault =
    defaultMode === 'none' || defaultMode === 'counts'
      ? defaultMetrics
      : defaultMode;
  const sorted = orderedSourceIds(order?.fields);
  const partitioned = orderedSourceIds(spec?.fields);
  const enabled = new Set<number>();
  const data = columns.flatMap((column, index) => {
    const name = column.path.map((field) => field.name).join('.');
    const override = properties[columnProperty + name];
    let inferred: MetricsMode;
    if (sorted.has(column.id)) {
      inferred = sortedDefault;
    } else if (wide && index < limit) {
      inferred = defaultMetrics;
    } else {
      inferred = defaultMode;
    }
    let mode: MetricsMode;
    if (partitioned.has(column.id)) {
      // Match Iceberg Java's full metrics for ordered partition sources.
      mode = 'full';
    } else if (override === undefined) {
      mode = inferred;
    } else {
      mode = parseMetricsMode(override, defaultMode);
    }
    if (
      mode === 'none' ||
      column.type === 'unknown' ||
      (fieldIds && !fieldIds.has(column.id))
    ) {
      return [];
    }
    enabled.add(column.id);
    if (column.repeated) {
      return [];
    }
    // Java obtains floating-point and spatial metrics directly from the value
    // writers.
    if (
      format === 'parquet' &&
      !parquetColumnStatisticsEnabled(properties, name) &&
      column.type !== 'variant' &&
      !isFloatingBound(column.type) &&
      !geospatialType(column.type)
    ) {
      return [];
    }
    return [{ ...column, mode }];
  });
  return { enabled, data, measureBytes };
}

function valueByteLength(
  type: Primitive,
): ((value: unknown) => number) | undefined {
  if (type === 'string') {
    return (value) => utf8Length(string(value, 'string'));
  }
  if (type === 'variant') {
    return (input) => {
      const { metadata, value } = variantBytes(input);
      return metadata.byteLength + value.byteLength;
    };
  }
  if (type === 'binary' || geospatialType(type)) {
    return (value) => binary(value).byteLength;
  }
}

// Flat Parquet decimals are already validated, unscaled coefficients.
function decimalMetrics(
  values: Iterable<unknown, unknown, unknown>, bounds: boolean,
): ColumnMetrics {
  let nulls = 0n;
  let min: bigint | undefined;
  let max: bigint | undefined;
  for (const value of values) {
    if (value == null) {
      nulls++;
    } else if (bounds && typeof value === 'bigint') {
      if (min === undefined || value < min) {min = value;}
      if (max === undefined || value > max) {max = value;}
    }
  }
  return {
    nulls, nans: 0n,
    lower: min === undefined ? null : signedBytes(min),
    upper: max === undefined ? null : signedBytes(max),
  };
}

function collectFileMetrics(
  { enabled, data, measureBytes }: ReturnType<typeof fileMetricsPlan>,
  readSource: typeof valueForWrite,
) {
  const fields = data.map((column) => {
    const summary: ColumnSummary =
      column.type === 'variant' && column.mode !== 'counts'
        ? variantBoundsSummary((type, bytes, upper) =>
            truncateBound(type, bytes, column.mode, upper),
          )
        : valueSummary(column.type, column.mode !== 'counts');
    const byteLength = measureBytes
      ? valueByteLength(column.type)
      : undefined;
    let bytes = 0n;
    return {
      ...column,
      summary,
      byteLength,
      add(value: unknown) {
        summary.add(value);
        if (byteLength && value != null) {
          bytes += BigInt(byteLength(value));
        }
      },
      totalBytes: () => byteLength ? bytes : undefined,
    };
  });
  let rows = 0n;
  return {
    get recordCount() {
      return rows;
    },
    add(row: Row): void {
      rows++;
      for (const { path, add } of fields) {
        add(readSource(row, path));
      }
    },
    addBatch(
      batch: readonly Row[] | FlatParquetRows,
      known?: ReadonlyMap<number, ColumnMetrics>,
    ): void {
      rows += BigInt(batch.length);
      const pending = known?.size
        ? fields.filter(({ id, summary, byteLength }) => {
            const column = known.get(id);
            return byteLength || !column || summary.merge?.(column) !== true;
          })
        : fields;
      if (pending.length === 0) {
        return;
      }
      if (batch instanceof FlatParquetRows) {
        for (const { path, add, type, summary, mode } of pending) {
          const values = batch.column(path[0].name);
          if (type.startsWith('decimal(') && summary.merge) {
            summary.merge(decimalMetrics(values, mode !== 'counts'));
            continue;
          }
          for (const value of values) {
            add(value);
          }
        }
      } else {
        for (const row of batch) {
          for (const { path, add } of pending) {
            add(readSource(row, path));
          }
        }
      }
    },
    finish(sizes: ReadonlyMap<number, bigint> | null = null): FileMetrics {
      const valueCounts = new Map<number, bigint>();
      const nullCounts = new Map<number, bigint>();
      const nanCounts = new Map<number, bigint>();
      const lowerBounds = new Map<number, Uint8Array>();
      const upperBounds = new Map<number, Uint8Array>();
      const totalBytes = measureBytes ? new Map<number, bigint>() : undefined;
      for (const { id, type, mode, summary, totalBytes: size } of fields) {
        const bytes = size();
        if (bytes !== undefined) {
          totalBytes?.set(id, bytes);
        }
        const { nulls, nans, lower, upper } = summary.finish();
        valueCounts.set(id, rows);
        nullCounts.set(id, nulls);
        if (isFloatingBound(type)) {
          nanCounts.set(id, nans);
        }
        const low =
          mode === 'counts' ? null : truncateBound(type, lower, mode, false);
        const high =
          mode === 'counts' ? null : truncateBound(type, upper, mode, true);
        if (low) {
          lowerBounds.set(id, low);
        }
        if (high) {
          upperBounds.set(id, high);
        }
      }
      const columnSizes =
        sizes && new Map([...sizes].filter(([id]) => enabled.has(id)));
      return {
        columnSizes: columnSizes?.size ? columnSizes : null,
        valueCounts: valueCounts.size ? valueCounts : null,
        nullCounts: nullCounts.size ? nullCounts : null,
        nanCounts: nanCounts.size ? nanCounts : null,
        lowerBounds: lowerBounds.size ? lowerBounds : null,
        upperBounds: upperBounds.size ? upperBounds : null,
        ...(totalBytes?.size && { totalBytes }),
      };
    },
  };
}

export function fileMetricsCollector(
  schema: Schema,
  properties: Readonly<Record<string, string>> = {},
  fieldIds: ReadonlySet<number>,
  readSource: typeof valueForWrite,
  spec: PartitionSpec,
  order?: SortOrder,
  measureBytes = false,
) {
  return collectFileMetrics(
    fileMetricsPlan(schema, properties, order, {
      fieldIds, spec, measureBytes,
    }),
    readSource,
  );
}

export function rollingFileMetrics(
  schema: Schema,
  properties: Readonly<Record<string, string>> | undefined,
  format: WriteFormat,
  order?: SortOrder,
  spec?: PartitionSpec,
  measureBytes = false,
) {
  return collectFileMetrics(
    fileMetricsPlan(schema, properties ?? {}, order, {
      format,
      measureBytes,
      ...(spec && { spec }),
    }),
    valueForWrite,
  );
}

export function fileMetricsWriter(
  schema: Schema,
  properties: Readonly<Record<string, string>> = {},
  order?: SortOrder,
  options?: FileMetricsOptions,
): (
  rows: readonly Row[] | FlatParquetRows,
  sizes: ReadonlyMap<number, bigint> | null,
  known?: ReadonlyMap<number, ColumnMetrics>,
) => FileMetrics {
  const plan = fileMetricsPlan(schema, properties, order, options);
  return (rows, sizes, known) => {
    const metrics = collectFileMetrics(plan, valueForWrite);
    metrics.addBatch(rows, known);
    return metrics.finish(sizes);
  };
}
