import { nonnegative } from '../field-validation.js';
import { rowIdField, sequenceField, timestampField }
  from '../../metadata/schema/columns.js';
import { IcebergError } from '../../errors.js';
import { geospatialType } from '../../geospatial/index.js';
import { object } from '../../metadata/index.js';
import type { Field, IcebergType } from '../../metadata/index.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import {
  columnStatsEndId,
  columnStatsStartId,
  rowIdStatsBaseId,
  sequenceStatsBaseId,
  timestampStatsBaseId,
  statsFieldIdWidth,
} from '../../metadata/schema/v4-field-ids.js';
import { storedParquetType } from '../../parquet/read/file/layout.js';
import { parquetChildById } from '../../parquet/schema.js';
import type { SchemaTree } from '../../parquet/types.js';
import type { V4FieldStats } from './types.js';

export const V4_CONTENT_STATS_ID = 146;

export function v4Field(
  id: number,
  name: string,
  type: IcebergType,
  required = false,
): Field {
  return { id, name, type, required };
}

export function v4Struct(fields: Field[]): IcebergType {
  return { type: 'struct', fields };
}

function baseId(id: number): number | undefined {
  if (id === sequenceField.id) {
    return sequenceStatsBaseId;
  }
  if (id === rowIdField.id) {
    return rowIdStatsBaseId;
  }
  if (id === timestampField.id) {
    return timestampStatsBaseId;
  }
  const base = columnStatsStartId + statsFieldIdWidth * id;
  if (Number.isInteger(id) && id > 0 && base < columnStatsEndId) {
    return base;
  }
}

function tableId(id: number): number | undefined {
  if (id === sequenceStatsBaseId) {
    return sequenceField.id;
  }
  if (id === rowIdStatsBaseId) {
    return rowIdField.id;
  }
  if (id === timestampStatsBaseId) {
    return timestampField.id;
  }
  const offset = id - columnStatsStartId;
  if (
    offset > 0 && id < columnStatsEndId && offset % statsFieldIdWidth === 0
  ) {
    return offset / statsFieldIdWidth;
  }
}

export function v4StatsFieldSupported(id: number): boolean {
  return baseId(id) !== undefined;
}

export type StatsLayout = Map<number, Field>;

const geoPointType = (base: number, upper: boolean): IcebergType => {
  const offset = base + (upper ? 14 : 10);
  return v4Struct(
    ['x', 'y', 'z', 'm'].map((name, index) =>
      v4Field(offset + index, name, 'double', index < 2),
    ),
  );
};

function storedBound(
  parent: SchemaTree,
  base: number,
  upper: boolean,
): Field | undefined {
  const id = base + (upper ? 2 : 1);
  const child = parquetChildById(parent, id);
  if (!child) {
    return;
  }
  const name = upper ? 'upper_bound' : 'lower_bound';
  if (child.element.logical_type?.type === 'VARIANT') {
    return v4Field(id, name, 'variant');
  }
  if (child.element.logical_type?.type === 'FILE' ||
    child.element.logical_type?.type === 'FINITE_VECTOR') {
    return;
  }
  if (child.children.length) {
    return v4Field(id, name, geoPointType(base, upper));
  }
  try {
    const type = storedParquetType(parent, [id]);
    if (type && type !== 'unknown') {
      return v4Field(id, name, type);
    }
  } catch {
    // Bounds with an unsupported physical type cannot be used for pruning.
  }
}

export function v4StatsReadLayout(
  tree: SchemaTree,
  statsFields?: ReadonlySet<number>,
): StatsLayout {
  const stats = parquetChildById(tree, V4_CONTENT_STATS_ID);
  const layout: StatsLayout = new Map();
  for (const child of stats?.children ?? []) {
    const { field_id: base } = child.element;
    if (base === undefined) {
      continue;
    }
    const id = tableId(base);
    if (id === undefined || (statsFields && !statsFields.has(id))) {
      continue;
    }
    if (layout.has(id)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Duplicate v4 content stats field ID ${base}`,
      );
    }
    const fields: Field[] = [];
    const lower = storedBound(child, base, false);
    const upper = storedBound(child, base, true);
    if (lower) {
      fields.push(lower);
    }
    if (upper) {
      fields.push(upper);
    }
    const counts = [
      'value_count',
      'null_value_count',
      'nan_value_count',
      'total_bytes',
    ];
    for (const [index, name] of counts.entries()) {
      const fieldId = base + 3 + index;
      if (parquetChildById(child, fieldId)) {
        fields.push(v4Field(fieldId, name, 'long'));
      }
    }
    if (fields.length) {
      layout.set(id, v4Field(base, `stats_${base}`, v4Struct(fields)));
    }
  }
  return layout;
}

export function v4StatsWriteLayout(fields: readonly Field[]): StatsLayout {
  const layout: StatsLayout = new Map();
  const names = new Set<string>();
  for (const { id, name, type, required } of fields) {
    const base = baseId(id);
    if (base === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Field ID ${id} is outside the v4 content stats range`,
      );
    }
    if (layout.has(id)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Duplicate v4 content stats field ID ${id}`,
      );
    }
    const fields = [v4Field(base + 3, 'value_count', 'long')];
    if (!required) {
      fields.push(v4Field(base + 4, 'null_value_count', 'long'));
    }
    if (typeof type === 'string' && type !== 'unknown' && type !== 'file') {
      const geo = geospatialType(type);
      if (!isVectorType(type)) {
        fields.unshift(
          v4Field(
            base + 1, 'lower_bound', geo ? geoPointType(base, false) : type,
          ),
          v4Field(
            base + 2, 'upper_bound', geo ? geoPointType(base, true) : type,
          ),
        );
      }
      if (type === 'float' || type === 'double') {
        fields.push(v4Field(base + 5, 'nan_value_count', 'long'));
      }
      if (type === 'string' || type === 'binary' || type === 'variant' || geo) {
        fields.push(v4Field(base + 6, 'total_bytes', 'long'));
      }
    }
    let physicalName = name;
    while (names.has(physicalName)) {
      physicalName += `_${id}`;
    }
    names.add(physicalName);
    layout.set(id, v4Field(base, physicalName, v4Struct(fields)));
  }
  return layout;
}

export function readV4ContentStats(
  value: unknown,
  layout: StatsLayout,
): ReadonlyMap<number, V4FieldStats> | undefined {
  if (value == null) {
    return;
  }
  const struct = object(value, 'v4 content stats');
  const result = new Map<number, V4FieldStats>();
  for (const [id, { name, type }] of layout) {
    if (struct[name] == null) {
      continue;
    }
    const item = object(struct[name], 'v4 field statistics');
    if (typeof type === 'string' || type.type !== 'struct') {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid v4 field statistics layout',
      );
    }
    const boundType = type.fields.find(
      (field) => field.name === 'lower_bound' || field.name === 'upper_bound',
    )?.type;
    result.set(id, {
      lowerBound: item.lower_bound ?? undefined,
      upperBound: item.upper_bound ?? undefined,
      boundType,
      valueCount:
        item.value_count == null
          ? undefined
          : nonnegative(item.value_count, 'value count'),
      nullCount:
        item.null_value_count == null
          ? undefined
          : nonnegative(item.null_value_count, 'null value count'),
      nanCount:
        item.nan_value_count == null
          ? undefined
          : nonnegative(item.nan_value_count, 'NaN value count'),
      totalBytes:
        item.total_bytes == null
          ? undefined
          : nonnegative(item.total_bytes, 'total bytes'),
    });
  }
  return result;
}

export function writeV4ContentStats(
  stats: ReadonlyMap<number, V4FieldStats> | undefined,
  layout: ReadonlyMap<number, Field>,
  omitted?: ReadonlySet<number>,
): unknown {
  if (!stats?.size) {
    return null;
  }
  const written: [string, unknown][] = [];
  for (const [id, value] of stats) {
    if (omitted?.has(id)) {
      continue;
    }
    const field = layout.get(id);
    if (
      !field ||
      typeof field.type === 'string' ||
      field.type.type !== 'struct'
    ) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        `Missing v4 content stats schema for field ID ${id}`,
      );
    }
    const metrics: Record<string, unknown> = {
      lower_bound: value.lowerBound,
      upper_bound: value.upperBound,
      value_count: value.valueCount,
      null_value_count: value.nullCount,
      nan_value_count: value.nanCount,
      total_bytes: value.totalBytes,
    };
    written.push([
      field.name,
      Object.fromEntries(
        field.type.fields.map(({ name }) => [name, metrics[name]]),
      ),
    ]);
  }
  return written.length ? Object.fromEntries(written) : null;
}
