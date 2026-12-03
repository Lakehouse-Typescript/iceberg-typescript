import type { RowGroup, SchemaElement, SchemaTree } from '../../types.js';
import { decimalParts } from '../../../metadata/index.js';
import type { Primitive } from '../../../metadata/index.js';
import { orderedParquetBounds, readParquetBound } from '../../layout.js';
import type { ParquetColumnStatistics } from '../../layout.js';
import type {
  PredicateMetrics,
  ValueRange,
  VariantField,
} from '../../../predicate/index.js';
import { decodeUtf8, formatUuid } from '../../../values/index.js';
import { encodeShreddedVariantPrimitive } from '../../../variant/primitive.js';
import {
  castVariant,
  variantCastIsTotal,
  variantDecimalType,
  variantType,
} from '../../../variant/values.js';
import { shreddedPath } from './variant-path.js';

interface Leaf {
  path: string;
  order: boolean | undefined;
  element: SchemaElement;
}

type VariantStatistics = (
  path: string,
  type: SchemaElement['type'],
) => ParquetColumnStatistics | undefined;

export interface ParquetVariantField {
  field: VariantField;
  typed: Leaf;
  fallback?: Leaf;
}

export function parquetVariantField(
  root: SchemaTree,
  field: VariantField,
  orderFor: (node: SchemaTree) => boolean | undefined,
): ParquetVariantField | undefined {
  // In a shredded object the binary remainder excludes each declared member.
  const parts = shreddedPath(root, field.members)?.at(-1);
  if (!parts) {
    return;
  }
  const leaf = (node: SchemaTree): Leaf => ({
    path: JSON.stringify(node.path),
    element: node.element,
    order: orderFor(node),
  });
  return {
    field,
    typed: leaf(parts.typed),
    ...(parts.fallback && { fallback: leaf(parts.fallback) }),
  };
}

const finiteCount = (value: unknown, limit: bigint): bigint | undefined =>
  typeof value === 'bigint' && value >= 0n && value <= limit
    ? value
    : undefined;

function encodedBound(
  leaf: Leaf,
  bytes: Uint8Array | undefined,
  upper: boolean,
): Uint8Array | undefined {
  if (!(bytes instanceof Uint8Array)) {
    return;
  }
  const { element } = leaf;
  const raw = readParquetBound(element, bytes);
  if (raw === undefined || Number.isNaN(raw)) {
    return;
  }
  const annotation = element.logical_type?.type;
  if (annotation === 'STRING' || element.converted_type === 'UTF8') {
    if (element.type !== 'BYTE_ARRAY' || !(raw instanceof Uint8Array)) {
      return;
    }
    return encodeShreddedVariantPrimitive(element, decodeUtf8(raw));
  }
  if (annotation === 'UUID') {
    if (
      element.type !== 'FIXED_LEN_BYTE_ARRAY' ||
      !(raw instanceof Uint8Array) ||
      raw.length !== 16
    ) {
      return;
    }
    return encodeShreddedVariantPrimitive(element, formatUuid(raw));
  }
  const floating = element.type === 'FLOAT' || element.type === 'DOUBLE';
  return encodeShreddedVariantPrimitive(
    element,
    (() => {
      if (floating && raw === 0) {
        if (upper) {
          return 0;
        }
        return -0;
      }
      return raw;
    })(),
  );
}

function castCoversType(
  leaf: Leaf,
  bytes: Uint8Array,
  target: Primitive,
): boolean {
  const source = variantType(bytes);
  if (variantCastIsTotal(source, target)) {
    return true;
  }
  const decimal = decimalParts(target);
  if (!decimal || !variantDecimalType(source)) {
    return false;
  }
  const logical = leaf.element.logical_type;
  const precision =
    logical?.type === 'DECIMAL' ? logical.precision : leaf.element.precision;
  return (
    bytes[1] === decimal[1] &&
    precision !== undefined &&
    precision <= decimal[0]
  );
}

function variantFieldKey({ id, path }: VariantField): string {
  return `${id}:${path}`;
}

export function parquetVariantGroupRanges(
  fields: readonly ParquetVariantField[],
  group: RowGroup,
  raw: readonly (ParquetColumnStatistics | undefined)[],
  recordCount: bigint,
): PredicateMetrics['variantFieldRange'] {
  if (!fields.length) {
    return;
  }
  return parquetVariantRanges(
    fields,
    recordCount,
    parquetVariantStatistics(group, raw, recordCount),
  );
}

export function parquetVariantStatistics(
  group: RowGroup,
  raw: readonly (ParquetColumnStatistics | undefined)[],
  recordCount: bigint,
): VariantStatistics {
  const stats = new Map<
    string,
    { type: SchemaElement['type']; value: ParquetColumnStatistics } | undefined
  >();
  for (const [index, chunk] of group.columns.entries()) {
    const meta = chunk.meta_data;
    if (!meta) {
      continue;
    }
    const key = JSON.stringify(meta.path_in_schema);
    const value = raw[index];
    stats.set(
      key,
      stats.has(key) ||
        meta.num_values !== recordCount ||
        chunk.file_path ||
        chunk.encrypted_column_metadata ||
        !value
        ? undefined
        : { type: meta.type, value },
    );
  }
  return (path, type) => {
    const item = stats.get(path);
    return item?.type === type ? item?.value : undefined;
  };
}

export function parquetVariantRanges(
  fields: readonly ParquetVariantField[],
  recordCount: bigint,
  statistics: VariantStatistics,
): PredicateMetrics['variantFieldRange'] {
  if (!fields.length) {
    return;
  }
  const columns = new Map(
    fields.map((field) => [variantFieldKey(field.field), field]),
  );
  const ranges = new Map<string, ValueRange | undefined>();
  const lookup = (leaf: Leaf) => statistics(leaf.path, leaf.element.type);
  const rawMaySupplyValue = (leaf: Leaf): boolean => {
    const info = lookup(leaf);
    if (!info) {
      return true;
    }
    if (info.nullCount === recordCount) {
      return false;
    }
    // With ordered equal bounds, every present binary value is a Variant null.
    const isVariantNull = (bytes: unknown) =>
      bytes instanceof Uint8Array && bytes.length === 1 && bytes[0] === 0;
    return !(
      leaf.order &&
      isVariantNull(info.minValue) &&
      isVariantNull(info.maxValue)
    );
  };
  const range = (
    { typed, fallback }: ParquetVariantField,
    type: Primitive,
  ): ValueRange | undefined => {
    if (fallback && rawMaySupplyValue(fallback)) {
      return;
    }
    const info = lookup(typed);
    if (!info) {
      return;
    }
    const nullCount = finiteCount(info.nullCount, recordCount);
    if (nullCount === recordCount) {
      return { nulls: true, nans: false, ordinary: false };
    }
    const floating =
      typed.element.type === 'FLOAT' || typed.element.type === 'DOUBLE';
    const nanCount = floating
      ? finiteCount(info.nanCount, recordCount - (nullCount ?? 0n))
      : 0n;
    const [min, max] = orderedParquetBounds(typed.element, info, typed.order);
    const low = encodedBound(typed, min, false);
    const high = encodedBound(typed, max, true);
    const source = low ?? high;
    const lower = low ? castVariant(low, type) : null;
    const upper = high ? castVariant(high, type) : null;
    return {
      nulls:
        nullCount !== 0n || !source || !castCoversType(typed, source, type),
      nans: (type === 'float' || type === 'double') && nanCount !== 0n,
      ordinary: (nullCount ?? 0n) + (nanCount ?? 0n) < recordCount,
      ...(lower !== null && !Number.isNaN(lower) && { lower }),
      ...(upper !== null && !Number.isNaN(upper) && { upper }),
    };
  };
  return (field, type) => {
    const key = variantFieldKey(field);
    const column = columns.get(key);
    if (!column) {
      return;
    }
    const cacheKey = JSON.stringify([key, type]);
    if (!ranges.has(cacheKey)) {
      try {
        ranges.set(cacheKey, range(column, type));
      } catch {
        ranges.set(cacheKey, undefined);
      }
    }
    return ranges.get(cacheKey);
  };
}
