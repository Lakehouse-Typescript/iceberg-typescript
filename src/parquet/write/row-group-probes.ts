import { IcebergError } from '../../errors.js';
import type { ParquetColumnData } from './nested-values.js';
import type { SchemaTree } from '../types.js';
import { estimateValueSize } from './dictionary.js';
import type { WriteSizes } from './size.js';
import type { WrittenRowGroup } from './types.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const smallGroupProbeRows = 100;
const compactProbeRows = 4096;
const flatGroupProbeBudget = 8 * bytesPerMebibyte;
const flatGroupBudget = 64 * bytesPerMebibyte;

function flatGroupFits(
  tree: SchemaTree,
  columns: ParquetColumnData[],
  start: number,
  count: number,
  byteBudget: number,
  textEstimate?: number,
): boolean {
  const overheadPerValue = 32;
  if (count * columns.length * overheadPerValue > byteBudget) {
    return false;
  }
  let bytes = textEstimate ?? 0;
  for (const [index, column] of columns.entries()) {
    const leaf = tree.children[index];
    if (!leaf) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        `Missing schema for Parquet column ${column.name}`,
      );
    }
    const { element, children } = leaf;
    const { type, type_length: typeLength } = element;
    if (children.length || !type) {
      return false;
    }
    bytes +=
      count * (overheadPerValue + estimateValueSize(0, type, typeLength));
    if (bytes > byteBudget) {
      return false;
    }
    if (type === 'BYTE_ARRAY' && textEstimate === undefined) {
      for (let row = start; row < start + count; row++) {
        const value = column.data[row];
        if (typeof value === 'string') {
          bytes += 3 * value.length;
        } else if (value instanceof Uint8Array) {
          bytes += value.byteLength;
        }
        if (bytes > byteBudget) {
          return false;
        }
      }
    }
  }
  return true;
}

function flatTextLooksCompressible(
  tree: SchemaTree,
  columns: ParquetColumnData[],
  rowCount: number,
): boolean {
  const sampleSize = 1024;
  for (const [index, { data }] of columns.entries()) {
    if (tree.children[index]?.element.type !== 'BYTE_ARRAY') {
      continue;
    }
    const distinct = new Set<string>();
    let present = 0;
    for (let sample = 0; sample < sampleSize; sample++) {
      const value = data[Math.floor((sample * rowCount) / sampleSize)];
      if (value == null) {
        continue;
      }
      if (typeof value !== 'string' || value.length > 64) {
        return false;
      }
      present++;
      distinct.add(value);
    }
    if (present && distinct.size * 3 > present * 2) {
      return false;
    }
  }
  return true;
}

export function canEncodeWholeFlatGroup(
  tree: SchemaTree,
  columns: ParquetColumnData[],
  rowCount: number,
  sizes: WriteSizes,
  properties: Readonly<Record<string, string>>,
  previousGroupRows?: number,
  textEstimate?: number,
): boolean {
  const budget = Math.min(flatGroupBudget, Number(sizes.rowGroupSize / 2n));
  return (
    flatGroupFits(tree, columns, 0, rowCount, budget, textEstimate) ||
    (!sizes.trackUncompressed &&
      (previousGroupRows === undefined || previousGroupRows >= rowCount) &&
      (properties['parquet.enable.dictionary'] ?? 'true').toLowerCase() ===
        'true' &&
      flatTextLooksCompressible(tree, columns, rowCount) &&
      flatGroupFits(
        tree,
        columns,
        0,
        rowCount,
        2 * flatGroupProbeBudget,
        textEstimate,
      ))
  );
}

function encodedDictionaryBytes(group: WrittenRowGroup): bigint {
  let total = 0n;
  for (const { meta_data: column } of group.columns) {
    if (column.dictionary_page_offset !== undefined) {
      total += column.data_page_offset - column.dictionary_page_offset;
    }
  }
  return total;
}

export function initialRowGroupProbe(
  tree: SchemaTree,
  columns: ParquetColumnData[],
  rowCount: number,
  rowGroupSize: bigint,
  properties: Readonly<Record<string, string>>,
  compressedTarget: boolean,
  fileLimit: bigint | undefined,
  previousGroupRows: number | undefined,
) {
  // Try a whole flat input when the uncompressed estimate has ample headroom.
  const initialBudget = Math.min(
    flatGroupBudget,
    Number(rowGroupSize / 2n),
    fileLimit === undefined ? Infinity : Number(fileLimit / 2n),
  );
  const fitsDirectly =
    rowCount <= smallGroupProbeRows ||
    flatGroupFits(tree, columns, 0, rowCount, initialBudget);
  const boundedFlatTrial =
    !fitsDirectly &&
    compressedTarget &&
    rowCount >= compactProbeRows * 6 &&
    rowGroupSize >= 65_536n &&
    (fileLimit === undefined || fileLimit >= rowGroupSize * 4n) &&
    (properties['parquet.enable.dictionary'] ?? 'true').toLowerCase() ===
      'true' &&
    flatTextLooksCompressible(tree, columns, rowCount) &&
    flatGroupFits(tree, columns, 0, rowCount, 2 * flatGroupProbeBudget);
  let nextCount: number;
  if (
    fitsDirectly ||
    (boundedFlatTrial &&
      previousGroupRows !== undefined &&
      previousGroupRows >= rowCount)
  ) {
    nextCount = rowCount;
  } else if (boundedFlatTrial) {
    nextCount = compactProbeRows;
  } else {
    nextCount = smallGroupProbeRows;
  }
  return { nextCount, boundedFlatTrial };
}

interface RowGroupProbe {
  tree: SchemaTree;
  columns: ParquetColumnData[];
  rowGroupSize: bigint;
  previousGroupRows: number | undefined;
  pageRowLimit: number;
  boundedFlatTrial: boolean;
  compressedTarget: boolean;
  trackUncompressed: boolean;
}

interface RowGroupTrial {
  count: number;
  start: number;
  remaining: number;
  measured: bigint;
  estimated: number;
  knownFit: number;
  flatProbe: boolean;
  group: WrittenRowGroup;
}

export function growRowGroupProbe(probe: RowGroupProbe, trial: RowGroupTrial) {
  const {
    tree, columns, rowGroupSize, previousGroupRows, pageRowLimit,
    boundedFlatTrial, compressedTarget, trackUncompressed,
  } = probe;
  const { count, start, remaining, measured, estimated, knownFit, group } =
    trial;
  let { flatProbe } = trial;
  const firstCompactProbe =
    boundedFlatTrial &&
    start === 0 &&
    count === compactProbeRows &&
    knownFit === 0;
  const ceiling = Math.min(
    remaining,
    count * (firstCompactProbe ? 32 : 16),
  );
  let retry = Math.min(ceiling, estimated);
  if (firstCompactProbe && measured * 4n < rowGroupSize) {
    // Repeated values pay for the dictionary once. Try a larger batch and
    // check the actual size.
    const dictionaryBytes = encodedDictionaryBytes(group);
    const projected = Math.floor(
      (1.7 * count * Number(rowGroupSize - dictionaryBytes)) /
        Number(measured - dictionaryBytes),
    );
    retry = Math.max(retry, Math.min(ceiling, projected));
  }
  if (flatProbe && knownFit === smallGroupProbeRows) {
    // Dictionary bytes can be reused as more data pages join the group.
    const dictionaryBytes = encodedDictionaryBytes(group);
    let projected = Math.floor(
      (count * Number(rowGroupSize - dictionaryBytes)) /
        Number(measured - dictionaryBytes),
    );
    if (start === 0 && previousGroupRows !== undefined) {
      const hinted = Math.min(remaining, previousGroupRows);
      // A new buffer can compress differently. Check its sample before
      // applying the hint.
      if (hinted <= 2 * projected) {
        projected = Math.max(projected, hinted);
      }
    }
    const expanded = Math.min(ceiling, projected);
    if (
      expanded > retry &&
      flatGroupFits(tree, columns, start, expanded, flatGroupBudget)
    ) {
      retry = expanded;
    }
  }
  if (
    count === smallGroupProbeRows &&
    !trackUncompressed &&
    measured * 8n < rowGroupSize
  ) {
    // A small compressed probe can skip an intermediate trial when the
    // larger flat input fits in memory.
    const seed =
      compressedTarget && start === 0 && previousGroupRows === undefined
        ? Math.max(
            count * 64,
            Math.min(pageRowLimit, Math.floor(remaining / 4)),
          )
        : count * 64;
    const larger = Math.min(remaining, seed, estimated);
    if (
      larger > retry &&
      flatGroupFits(tree, columns, start, larger, flatGroupProbeBudget)
    ) {
      flatProbe = compressedTarget;
      retry = larger;
    }
  }
  return { retry, flatProbe };
}
