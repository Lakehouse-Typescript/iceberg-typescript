import { IcebergError } from '../../errors.js';
import type { IcebergType, Schema } from '../index.js';
import {
  defaultNameMappingProperty,
  updateDefaultNameMapping,
} from '../name-mapping.js';

export const parquetStatisticsPrefix = 'write.parquet.stats-enabled.column.';
export const parquetDictionaryPrefix =
  'write.parquet.dict-encoding-enabled.column.';
export const parquetPageIndexProperty = 'write.parquet.page-index-enabled';
export const parquetByteStreamSplitProperty = 'parquet.enable.bytestreamsplit';
export const parquetByteStreamSplitPrefix =
  parquetByteStreamSplitProperty + '#';
export const parquetColumnCodecPrefix =
  'write.parquet.compression-codec.column.';
export const parquetColumnLevelPrefix =
  'write.parquet.compression-level.column.';
export const parquetDeleteColumnCodecPrefix =
  'write.delete.parquet.compression-codec.column.';
export const parquetDeleteColumnLevelPrefix =
  'write.delete.parquet.compression-level.column.';
export const parquetEncodingPrefix = 'write.parquet.encoding.column.';
export const parquetDeleteEncodingPrefix =
  'write.delete.parquet.encoding.column.';

export function parquetColumnStatisticsEnabled(
  properties: Readonly<Record<string, string>>,
  name: string,
): boolean {
  const value = properties[parquetStatisticsPrefix + name];
  return value === undefined || value.toLowerCase() === 'true';
}

const columnPrefixes: readonly string[] = [
  'write.metadata.metrics.column.',
  'write.parquet.bloom-filter-enabled.column.',
  'write.parquet.bloom-filter-fpp.column.',
  'write.parquet.bloom-filter-ndv.column.',
  parquetStatisticsPrefix,
  parquetDictionaryPrefix,
  parquetByteStreamSplitPrefix,
  parquetColumnCodecPrefix,
  parquetColumnLevelPrefix,
  parquetDeleteColumnCodecPrefix,
  parquetDeleteColumnLevelPrefix,
  parquetEncodingPrefix,
  parquetDeleteEncodingPrefix,
];

function columnNames(schema: Schema) {
  const byId = new Map<number, string>();
  const byName = new Map<string, number[]>();
  const add = (id: number, name: string, type: IcebergType): void => {
    if (typeof type !== 'string') {
      visit(type, name + '.');
      return;
    }
    byId.set(id, name);
    const ids = byName.get(name) ?? [];
    ids.push(id);
    byName.set(name, ids);
  };
  const visit = (type: Exclude<IcebergType, string>, prefix: string): void => {
    switch (type.type) {
      case 'struct':
        for (const field of type.fields) {
          add(field.id, prefix + field.name, field.type);
        }
        break;
      case 'list':
        add(type['element-id'], prefix + 'element', type.element);
        break;
      case 'map':
        add(type['key-id'], prefix + 'key', type.key);
        add(type['value-id'], prefix + 'value', type.value);
        break;
    }
  };
  visit(schema, '');
  return { byId, byName };
}

export function planColumnPropertyChanges(
  before: Schema,
  after: Schema,
  properties: Readonly<Record<string, string>> = {},
):
  | {
      properties: Record<string, string>;
      updates: Record<string, string>;
      removals: string[];
    }
  | undefined {
  const configured = Object.entries(properties).flatMap(([key, value]) => {
    const prefix = columnPrefixes.find((prefix) => key.startsWith(prefix));
    return prefix ? [{ key, prefix, value }] : [];
  });
  const mapping = updateDefaultNameMapping(
    before,
    after,
    properties[defaultNameMappingProperty],
  );
  if (!configured.length && mapping === undefined) {
    return;
  }

  const oldNames = columnNames(before).byName;
  const newNames = columnNames(after);
  const next = new Map(Object.entries(properties));
  if (mapping !== undefined) {
    next.set(defaultNameMappingProperty, mapping);
  }
  const moved = new Map<
    string,
    { path: string; value: string; ids: Set<number> }
  >();
  for (const { key, prefix, value } of configured) {
    const ids = oldNames.get(key.slice(prefix.length));
    if (!ids) {
      continue;
    }
    next.delete(key);
    for (const id of ids) {
      const path = newNames.byId.get(id);
      if (path === undefined) {
        continue;
      }
      const target = prefix + path;
      const previous = moved.get(target);
      if (previous && previous.value !== value) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Conflicting column settings for ${target}`,
        );
      }
      if (previous) {
        previous.ids.add(id);
      } else {
        moved.set(target, { path, value, ids: new Set([id]) });
      }
    }
  }

  // Apply the moves together so simultaneous name swaps cannot overwrite either
  // setting.
  for (const [key, { path, value, ids }] of moved) {
    if (newNames.byName.get(path)?.some((id) => !ids.has(id))) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Ambiguous column settings for ${key}`,
      );
    }
    next.set(key, value);
  }
  const updates = [...next].filter(([key, value]) => properties[key] !== value);
  const removals = Object.keys(properties).filter((key) => !next.has(key));
  if (!updates.length && !removals.length) {
    return;
  }
  return {
    properties: Object.fromEntries(next),
    updates: Object.fromEntries(updates),
    removals,
  };
}
