import { positiveLongProperty } from '../../metadata/schema/values.js';
import { IcebergError } from '../../errors.js';
import {
  defaultParquetPageValues, maxDecodedPageBytes, maxParquetPageField,
} from '../format.js';
import type { ColumnChunk } from '../types.js';
import {
  parquetPageIndexProperty,
} from '../../metadata/schema/column-properties.js';
import { parquetLeafGroupWriter } from './column/leaf-group-writer.js';
import {
  growRowGroupProbe,
  initialRowGroupProbe,
} from './row-group-probes.js';
import type { ByteWriter } from './pages/byte-writer.js';
import type { DataPageType } from './column/writer.js';
import type { ParquetColumnCompression } from '../compression.js';
import { writeOffsetIndex } from './file-writer.js';
import type { ParquetWriter } from './file-writer.js';
import type { ParquetColumnData } from './column/nested-values.js';
import { parquetSchema } from '../schema.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export { parquetLeafGroupWriter } from './column/leaf-group-writer.js';
export { canEncodeWholeFlatGroup } from './row-group-probes.js';

export class ParquetDataSizeLimitError extends Error {
  readonly icebergCode = 'DATA_SIZE_LIMIT';

  constructor(
    readonly rows: number,
    readonly bytes: number,
    readonly rowsBeforeGroup: number,
    readonly bytesBeforeGroup: number,
  ) {
    super('Parquet data pages exceed the file size target');
  }
}

export function writeSinglePageOffsetIndexes(
  writer: ParquetWriter,
  firstGroup = 0,
): void {
  const indexed = new Set<ColumnChunk>();
  for (const { chunk, offsetIndex } of writer.pendingIndexes) {
    if (offsetIndex && offsetIndex.page_locations.length > 1) {
      indexed.add(chunk);
    }
  }
  for (const group of writer.rowGroups.slice(firstGroup)) {
    for (const chunk of group.columns) {
      const metadata = chunk.meta_data;
      if (indexed.has(chunk)) {
        continue;
      }
      // Multiple-page chunks supply their own offsets.
      const offset = metadata.data_page_offset;
      const chunkStart = metadata.dictionary_page_offset ?? offset;
      const size = chunkStart + metadata.total_compressed_size - offset;
      if (size <= 0n || size > maxParquetPageField) {
        continue;
      }
      const start = writer.writer.position;
      writeOffsetIndex(writer.writer, [
        { offset, compressed_page_size: Number(size), first_row_index: 0n },
      ]);
      chunk.offset_index_offset = BigInt(start);
      chunk.offset_index_length = writer.writer.position - start;
    }
  }
}

export type WriteSizes = {
  pageSize: number;
  maxDecodedPageBytes: number;
  maxPageValues: number;
  dictionarySize: number;
  rowGroupSize: bigint;
  pageRowLimit: number;
  pageType: DataPageType;
  trackUncompressed: boolean;
  pageIndexes: boolean;
  deleteFile: boolean;
};

export function parquetWriteSizes(
  properties: Readonly<Record<string, string>>,
  deleteFile: boolean,
): WriteSizes {
  const propertyKey = (name: string) => {
    const override = `write.delete.parquet.${name}`;
    return deleteFile && properties[override] !== undefined
      ? override
      : `write.parquet.${name}`;
  };
  const positiveInteger = (
    name: string,
    fallback: number,
    limit?: number,
  ): bigint => {
    const key = propertyKey(name);
    const value = properties[key];
    if (value === undefined) {
      return BigInt(fallback);
    }
    return positiveLongProperty(
      value, key, limit === undefined ? undefined : BigInt(limit),
    );
  };
  const versionKey = propertyKey('page-version');
  const version = properties[versionKey] ?? 'v2';
  let pageType: DataPageType | undefined;
  if (version === 'v1' || version === 'PARQUET_1_0') {
    pageType = 'DATA_PAGE';
  } else if (version === 'v2' || version === 'PARQUET_2_0') {
    pageType = 'DATA_PAGE_V2';
  } else {
    pageType = undefined;
  }
  if (!pageType) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${versionKey}=${version}. Expected v1 or v2`,
    );
  }
  return {
    rowGroupSize: positiveInteger(
      'row-group-size-bytes', 128 * bytesPerMebibyte,
    ),
    pageSize: Number(
      positiveInteger(
        'page-size-bytes', bytesPerMebibyte, maxParquetPageField,
      ),
    ),
    maxDecodedPageBytes: Number(positiveInteger(
      'max-decoded-page-bytes', maxDecodedPageBytes, maxParquetPageField,
    )),
    maxPageValues: Number(positiveInteger(
      'max-page-values', defaultParquetPageValues, maxParquetPageField,
    )),
    pageRowLimit: Number(
      positiveInteger('page-row-limit', 20_000, maxParquetPageField),
    ),
    pageType,
    dictionarySize: Number(
      positiveInteger(
        'dict-size-bytes', 2 * bytesPerMebibyte, maxParquetPageField,
      ),
    ),
    trackUncompressed:
      properties[
        'write.parquet.row-group-size-track-uncompressed'
      ]?.toLowerCase() === 'true',
    pageIndexes:
      !deleteFile &&
      (properties[parquetPageIndexProperty] ?? 'true').toLowerCase() === 'true',
    deleteFile,
  };
}

function sliceRowGroupColumns(
  columns: ParquetColumnData[],
  start: number,
  end: number,
  rowCount: number,
): ParquetColumnData[] {
  return start === 0 && end === rowCount
      ? columns
      : columns.map(({ name, data }) => ({
          name,
          data:
            data instanceof Int32Array || data instanceof Uint8Array
              ? data.subarray(start, end)
              : data.slice(start, end),
        }));
}

function checkParquetDataLimit(
  fileLimit: bigint | undefined,
  acceptedBytes: number,
  end: number,
  start: number,
  position: number,
): void {
  // Completed page data stays in the file. Modular encryption adds
  // framing to these pages.
  if (fileLimit !== undefined && BigInt(acceptedBytes) > fileLimit) {
    throw new ParquetDataSizeLimitError(
      end,
      acceptedBytes,
      start,
      position,
    );
  }
}

interface RowGroupWriteOptions {
  geospatial: ReadonlySet<number>;
  shreddedVariants: ReadonlySet<number>;
  columnCompression: ParquetColumnCompression | undefined;
  fileLimit: bigint | undefined;
  previousGroupRows?: number | undefined;
}

export function writeSizedRowGroups(
  writer: ParquetWriter,
  bytes: ByteWriter,
  columns: ParquetColumnData[],
  rowCount: number,
  sizes: WriteSizes,
  properties: Readonly<Record<string, string>>,
  {
    geospatial, shreddedVariants, columnCompression, fileLimit,
    previousGroupRows,
  }: RowGroupWriteOptions,
): number | undefined {
  const { rowGroupSize, trackUncompressed } = sizes;
  const compressedTarget =
    !trackUncompressed && writer.codec !== 'UNCOMPRESSED';
  const tree = parquetSchema({ schema: writer.schema });
  const writeGroup = parquetLeafGroupWriter(
    writer,
    tree,
    sizes,
    properties,
    geospatial,
    shreddedVariants,
    columnCompression,
  );
  const initial = initialRowGroupProbe(
    tree,
    columns,
    rowCount,
    rowGroupSize,
    properties,
    compressedTarget,
    fileLimit,
    previousGroupRows,
  );
  let nextCount = initial.nextCount;
  const probe = {
    tree,
    columns,
    rowGroupSize,
    previousGroupRows,
    pageRowLimit: sizes.pageRowLimit,
    boundedFlatTrial: initial.boundedFlatTrial,
    compressedTarget,
    trackUncompressed,
  };
  let largestGroup = 0;
  let estimatedGroupRows: number | undefined;
  let start = 0;
  while (start < rowCount) {
    const remaining = rowCount - start;
    const position = bytes.offset;
    const groups = writer.rowGroups.length;
    const indexes = writer.pendingIndexes.length;
    const rows = writer.rowCount;
    let count = Math.min(remaining, nextCount);
    let knownFit = 0;
    let shrinking = false;
    let flatProbe = false;
    for (;;) {
      const end = start + count;
      const columnData = sliceRowGroupColumns(columns, start, end, rowCount);
      const group = writeGroup(columnData, count);
      const measured = trackUncompressed
        ? group.total_byte_size
        : BigInt(bytes.offset - position);
      const estimated = Math.max(
        1,
        Math.floor(
          count * (Number(rowGroupSize) / Math.max(1, Number(measured))),
        ),
      );
      let retry: number;
      if (measured > rowGroupSize && count > 1) {
        const width = count - knownFit;
        retry = Math.max(
          1,
          knownFit + Math.floor(width / 4),
          Math.min(estimated, count - Math.ceil(width / 4)),
        );
        shrinking = true;
      } else if (
        !shrinking &&
        measured * 2n < rowGroupSize &&
        count < remaining
      ) {
        const next = growRowGroupProbe(probe, {
          count,
          start,
          remaining,
          measured,
          estimated,
          knownFit,
          flatProbe,
          group,
        });
        retry = next.retry;
        flatProbe = next.flatProbe;
        knownFit = count;
      } else {
        checkParquetDataLimit(fileLimit, bytes.offset, end, start, position);
        start = end;
        nextCount = Math.min(count * 16, estimated);
        if (compressedTarget && count > largestGroup) {
          largestGroup = count;
          estimatedGroupRows = Math.min(count * 2, estimated);
        }
        break;
      }
      // Discard the trial before writing another group at the same file offset.
      bytes.offset = position;
      writer.rowGroups.length = groups;
      writer.pendingIndexes.length = indexes;
      writer.rowCount = rows;
      count = retry;
    }
  }
  return estimatedGroupRows;
}
