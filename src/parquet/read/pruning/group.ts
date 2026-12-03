import type { ParquetPageLimits } from '../limits.js';
import type { ParquetPruningStatistics } from '../../layout.js';
import type { ColumnMetaData, RowGroup, SchemaTree } from '../../types.js';
import { orderedParquetBounds } from '../../layout.js';
import { parquetVariantGroupRanges } from '../projection/variant-pruning.js';
import type { PredicateMetrics } from '../../../predicate/index.js';
import {
  parquetBloomProbe,
  mightContainParquetValue,
} from '../encoding/bloom.js';
import type { Primitive } from '../../../metadata/index.js';
import { decodeParquetDictionary } from '../../dictionary.js';
import {
  parquetCompressors,
  parquetDecodedValueReader,
  parquetDecoderElement,
  parquetPrimitiveReader,
} from '../values/index.js';
import { int32, primitiveValue } from '../../../values/index.js';
import { encodeSingleValue } from '../../../metrics/bounds-values.js';
import { encodeGeospatialBound } from '../../../geospatial/metrics.js';
import type {
  PruningColumn,
  PruningFields,
  ParquetReadPruning,
  ParquetMembership,
  MissingParquetColumn,
  ParquetGroupMatcher,
  PrunablePrimitive,
} from './types.js';
import {
  orderedPrimitive,
  parquetBounds,
  addMissingParquetMetrics,
} from './bounds.js';

export function parquetGroupMatcher(
  fields: PruningFields,
  predicate: ParquetReadPruning,
  statistics: ParquetPruningStatistics,
  membership: ParquetMembership | undefined,
  missingColumns: readonly MissingParquetColumn[],
  pageLimits?: ParquetPageLimits,
): ParquetGroupMatcher {
  return async (group, ordinal, length) => {
    const raw = statistics.groups[ordinal];
    if (!raw || raw.length !== group.columns.length) {
      return 'some';
    }
    const { metrics, candidates, promotedDates } = groupMetrics(
      fields, predicate, group, raw, length, !!membership,
    );
    addMissingParquetMetrics(metrics, missingColumns);
    if (!predicate.mightMatch(metrics)) {
      return 'none';
    }
    if (
      (!promotedDates ||
        promotedDates.every(
          (id) => metrics.lowerBounds.has(id) && metrics.upperBounds.has(id),
        )) &&
      predicate.allMatch?.(metrics)
    ) {
      return 'all';
    }
    if (!membership || !candidates.length) {
      return 'some';
    }
    const hasBloom = await applyGroupBloom(
      metrics, membership, group, ordinal, candidates,
    );
    if (hasBloom && !predicate.mightMatch(metrics)) {
      return 'none';
    }
    const hasDictionary = await applyGroupDictionaries(
      metrics, membership, group, ordinal, candidates, pageLimits,
    );
    if (!hasDictionary) {
      return 'some';
    }
    return predicate.mightMatch(metrics) ? 'some' : 'none';
  };
}

type GroupStatistics = ParquetPruningStatistics['groups'][number];
type ColumnStatistics = NonNullable<GroupStatistics[number]>;

interface MembershipCandidate {
  id: number;
  index: number;
  node: SchemaTree;
  type: PrunablePrimitive;
  meta: ColumnMetaData;
}

interface GroupCounts {
  recordCount: bigint;
  valueCounts: Map<number, bigint>;
  nullCounts: Map<number, bigint>;
  nanCounts: Map<number, bigint>;
  lowerBounds: Map<number, Uint8Array>;
  upperBounds: Map<number, Uint8Array>;
}

function groupMetrics(
  { columns, variants }: PruningFields,
  predicate: ParquetReadPruning,
  group: RowGroup,
  raw: GroupStatistics,
  length: number,
  hasMembership: boolean,
) {
  const recordCount = BigInt(length);
  const metrics: GroupCounts & PredicateMetrics = {
    recordCount,
    valueCounts: new Map<number, bigint>(),
    nullCounts: new Map<number, bigint>(),
    nanCounts: new Map<number, bigint>(),
    lowerBounds: new Map<number, Uint8Array>(),
    upperBounds: new Map<number, Uint8Array>(),
  };
  let promotedDates: number[] | undefined;
  const candidates: MembershipCandidate[] = [];
  for (const [index, chunk] of group.columns.entries()) {
    const meta = chunk.meta_data;
    const stats = raw[index];
    if (
      !meta ||
      meta.num_values !== recordCount ||
      chunk.file_path ||
      chunk.encrypted_column_metadata
    ) {
      continue;
    }
    const column = columns.get(JSON.stringify(meta.path_in_schema));
    if (!column) {
      continue;
    }
    const { node, id, type } = column;
    if (
      !column.geospatial && hasMembership && predicate.bloomFieldIds?.has(id)
    ) {
      candidates.push({ id, index, node, type, meta });
    }
    if (
      predicate.allMatch &&
      (type === 'timestamp' || type === 'timestamp_ns') &&
      (node.element.logical_type?.type === 'DATE' ||
        node.element.converted_type === 'DATE') &&
      stats?.nullCount !== recordCount
    ) {
      (promotedDates ??= []).push(id);
    }
    if (column.geospatial) {
      const bounds = meta.geospatial_statistics?.bbox;
      if (bounds) {
        const { xmin, xmax, ymin, ymax, zmin, zmax, mmin, mmax } = bounds;
        metrics.lowerBounds.set(
          id, encodeGeospatialBound(xmin, ymin, zmin, mmin),
        );
        metrics.upperBounds.set(
          id, encodeGeospatialBound(xmax, ymax, zmax, mmax),
        );
      }
    } else if (stats) {
      addChunkStatistics(metrics, column, stats);
    }
  }
  const variantFieldRange = parquetVariantGroupRanges(
    variants,
    group,
    raw,
    recordCount,
  );
  if (variantFieldRange) {
    metrics.variantFieldRange = variantFieldRange;
  }
  return { metrics, candidates, promotedDates };
}

function addChunkStatistics(
  {
    recordCount, valueCounts, nullCounts, nanCounts, lowerBounds, upperBounds,
  }: GroupCounts,
  { node, id, type, order }: PruningColumn,
  stats: ColumnStatistics,
): void {
  valueCounts.set(id, recordCount);
  const nullCount = stats.nullCount;
  if (
    typeof nullCount === 'bigint' &&
    nullCount >= 0n &&
    nullCount <= recordCount
  ) {
    nullCounts.set(id, nullCount);
  }
  const floating =
    node.element.type === 'FLOAT' || node.element.type === 'DOUBLE';
  const nanCount = stats.nanCount;
  if (
    floating &&
    typeof nanCount === 'bigint' &&
    nanCount >= 0n &&
    nanCount <= recordCount - (nullCounts.get(id) ?? 0n)
  ) {
    nanCounts.set(id, nanCount);
  }
  if (!orderedPrimitive(node)) {
    return;
  }
  const [min, max] = orderedParquetBounds(node.element, stats, order);
  try {
    const bounds = parquetBounds(node, type, min, max);
    if (!bounds) {
      return;
    }
    const [lower, upper] = bounds;
    if (lower !== undefined) {
      lowerBounds.set(id, lower);
    }
    if (upper !== undefined) {
      upperBounds.set(id, upper);
    }
  } catch {
    lowerBounds.delete(id);
    upperBounds.delete(id);
  }
}

async function applyGroupBloom(
  metrics: PredicateMetrics,
  membership: ParquetMembership,
  group: RowGroup,
  ordinal: number,
  candidates: readonly MembershipCandidate[],
): Promise<boolean> {
  const filters = new Map<
    number,
    {
      bitset: Uint32Array;
      probe: NonNullable<ReturnType<typeof parquetBloomProbe>>;
    }
  >();
  await Promise.all(
    candidates.map(async ({ id, index, node, type, meta }) => {
      if (meta.bloom_filter_offset === undefined) {
        return;
      }
      const probe = parquetBloomProbe(node.element, type);
      if (!probe) {
        return;
      }
      try {
        const bitset = await membership.bloom(group, ordinal, index);
        if (bitset) {
          filters.set(id, { bitset, probe });
        }
      } catch {
        // An unavailable optional index leaves the group's bounds in effect.
      }
    }),
  );
  if (filters.size) {
    metrics.mightContain = (id, type, literal) => {
      const filter = filters.get(id);
      return (
        !filter ||
        mightContainParquetValue(filter.bitset, filter.probe, type, literal)
      );
    };

  }

  return filters.size > 0;
}

async function applyGroupDictionaries(
  metrics: PredicateMetrics,
  membership: ParquetMembership,
  group: RowGroup,
  ordinal: number,
  candidates: readonly MembershipCandidate[],
  pageLimits?: ParquetPageLimits,
): Promise<boolean> {
  const dictionaries = new Map<
    number,
    { type: Primitive; values: ReadonlySet<string | number> }
  >();
  await Promise.all(
    candidates.map(async ({ id, index, node, type, meta }) => {
      if (
        meta.dictionary_page_offset === undefined ||
        node.element.type !== meta.type
      ) {
        return;
      }
      try {
        let cacheType: 'int' | 'string' | undefined;
        if (type === 'int' && meta.type === 'INT32') {
          cacheType = 'int';
        } else if (type === 'string') {
          cacheType = 'string';
        } else {
          cacheType = undefined;
        }
        const cache = pageLimits ? undefined : membership.valueDictionaries;
        const saved = cacheType && cache?.get(cacheType, ordinal, index);
        if (saved) {
          dictionaries.set(id, { type, values: saved });
          return;
        }
        const page = await membership.dictionary(group, ordinal, index);
        if (!page) {
          return;
        }
        const entries = decodeParquetDictionary(
          page,
          meta,
          node.element.type_length,
          parquetCompressors,
          pageLimits,
        );
        if (!entries) {
          return;
        }
        const convert = parquetDecodedValueReader(
          parquetDecoderElement(node.element),
        );
        if (type === 'int' && entries instanceof Int32Array && !convert) {
          const values = new Set(entries);
          dictionaries.set(id, { type, values });
          cache?.remember('int', ordinal, index, values);
        } else {
          const values = new Set<string | number>();
          const read = parquetPrimitiveReader(node.element, type);
          for (const entry of entries) {
            values.add(
              dictionaryKey(type, read(convert ? convert(entry) : entry)),
            );
          }
          dictionaries.set(id, { type, values });
          if (cacheType === 'string') {
            cache?.remember(cacheType, ordinal, index, values);
          }
        }
        membership.rememberDictionary?.(
          Number(meta.dictionary_page_offset),
          page,
        );
      } catch {
        // Inconclusive dictionaries leave the existing bounds and Bloom
        // filters in effect.
      }
    }),
  );
  if (!dictionaries.size) {
    return false;
  }
  const bloomMightContain = metrics.mightContain;
  metrics.mightContain = (id, type, literal) => {
    if (bloomMightContain?.(id, type, literal) === false) {
      return false;
    }
    const dictionary = dictionaries.get(id);
    if (!dictionary || type !== dictionary.type) {
      return true;
    }
    try {
      return dictionary.values.has(dictionaryKey(type, literal));
    } catch {
      return true;
    }
  };
  return true;
}

function dictionaryKey(type: Primitive, value: unknown): string | number {
  if (type === 'int') {
    return int32(value, 'Parquet dictionary integer');
  }
  if (type === 'string') {
    return primitiveValue(type, value);
  }
  if (Number.isNaN(value)) {
    return 'NaN';
  }
  // Treat the signs of zero as one dictionary key for conservative membership.
  const bytes = encodeSingleValue(type, value === 0 ? 0 : value);
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString(
    'base64',
  );
}
