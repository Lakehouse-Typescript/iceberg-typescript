import {
  defaultParquetFooterBytes, parquetMagic,
} from '../../format.js';
import {
  ColumnChunkField,
  ColumnMetaDataField,
  ColumnOrderField,
  FileMetaDataField,
  RowGroupField,
  SortingColumnField,
} from '../../thrift-fields.js';
import { IcebergError } from '../../../errors.js';
import type { BufferRangeFile } from '../../../io/files/file-io.js';
import type {
  ColumnChunk,
  FileMetaData,
  RowGroup,
  SchemaElement,
} from '../../types.js';
import { maxSchemaElements } from '../../schema.js';
import type {
  ParquetColumnStatistics,
  ParquetPruningStatistics,
} from '../../layout.js';
import {
  readCompactStruct,
  wireList,
  wireStruct,
  wireStructures,
} from '../../thrift.js';
import type { WireStruct } from '../../thrift.js';
import {
  boolean, columnMetadata, columnPruningStatistics, i64, keyValues,
  number, optionalLong, optionalNumber, string,
} from './footer-fields.js';
import { schemaElement } from './footer-schema.js';
import { parquetFooterReadBytes } from './opening-range.js';
import { ownParquetRange } from './ranges.js';
import { checkReadLimit, parquetFooterLimit } from '../../../io/read/limits.js';

function chunk(
  wire: WireStruct,
  metadata: WireStruct | undefined,
  element: SchemaElement | undefined,
  statistics: WireStruct | undefined,
): ColumnChunk {
  return {
    ...(wire[ColumnChunkField.filePath] !== undefined && {
      file_path: string(wire[ColumnChunkField.filePath], 'column file path'),
    }),
    file_offset: i64(wire[ColumnChunkField.fileOffset], 'column file offset'),
    ...(metadata && {
      meta_data: columnMetadata(metadata, element, statistics),
    }),
    offset_index_offset: optionalLong(
      wire[ColumnChunkField.offsetIndexOffset],
    ),
    offset_index_length: optionalNumber(
      wire[ColumnChunkField.offsetIndexLength],
    ),
    column_index_offset: optionalLong(
      wire[ColumnChunkField.columnIndexOffset],
    ),
    column_index_length: optionalNumber(
      wire[ColumnChunkField.columnIndexLength],
    ),
    crypto_metadata: wireStruct(wire[ColumnChunkField.cryptoMetadata]),
    encrypted_column_metadata:
      wire[ColumnChunkField.encryptedColumnMetadata] instanceof Uint8Array
        ? wire[ColumnChunkField.encryptedColumnMetadata]
        : undefined,
  };
}

function rowGroup(
  wire: WireStruct,
  leaves: readonly SchemaElement[],
  pruning: ParquetPruningStatistics['groups'] | undefined,
  includeColumnStatistics: boolean,
): RowGroup {
  const columns = wireStructures(
    wire[RowGroupField.columns],
    'row-group columns',
  );
  const statistics = pruning &&
    new Array<ParquetColumnStatistics | undefined>(columns.length);
  if (statistics) {
    pruning.push(statistics);
  }
  const group: RowGroup = {
    columns: columns.map((column, index) => {
      const metadata = wireStruct(column[ColumnChunkField.metaData]);
      const bounds = statistics || includeColumnStatistics
        ? wireStruct(metadata?.[ColumnMetaDataField.statistics]) : undefined;
      if (statistics) {
        statistics[index] = columnPruningStatistics(bounds);
      }
      return chunk(
        column,
        metadata,
        leaves[index],
        includeColumnStatistics ? bounds : undefined,
      );
    }),
    total_byte_size: i64(wire[RowGroupField.totalByteSize], 'row-group size'),
    num_rows: i64(wire[RowGroupField.numRows], 'row-group row count'),
    file_offset: optionalLong(wire[RowGroupField.fileOffset]),
    total_compressed_size: optionalLong(
      wire[RowGroupField.totalCompressedSize],
    ),
    ordinal: optionalNumber(wire[RowGroupField.ordinal]),
  };
  if (wire[RowGroupField.sortingColumns]) {
    group.sorting_columns = wireStructures(
      wire[RowGroupField.sortingColumns],
      'sorting columns',
    ).map((column) => ({
      column_idx: number(
        column[SortingColumnField.columnIdx],
        'sort column index',
      ),
      descending: boolean(
        column[SortingColumnField.descending],
        'descending sort order',
      ),
      nulls_first: boolean(
        column[SortingColumnField.nullsFirst],
        'sort null order',
      ),
    }));
  }
  return group;
}

/**
 * Parses a bounded Thrift footer. The caller owns trailer and encryption
 * framing.
 */
export function parseParquetFooter(
  footer: Uint8Array,
  authenticated = false,
  maxFooterBytes = defaultParquetFooterBytes,
): ReturnType<typeof decodeFooter> {
  return decodeFooter(footer, authenticated, true, true, maxFooterBytes);
}

/** Scans use the encoded bounds directly for pruning. */
export function parseParquetScanFooter(
  footer: Uint8Array,
  includePruning = true,
  maxFooterBytes = defaultParquetFooterBytes,
): {
  metadata: FileMetaData;
  statistics: ParquetPruningStatistics;
} {
  const { metadata, statistics } = decodeFooter(
    footer, false, false, includePruning, maxFooterBytes,
  );
  return { metadata, statistics };
}

function decodeFooter(
  footer: Uint8Array,
  authenticated: boolean,
  includeColumnStatistics: boolean,
  includePruning = true,
  maxFooterBytes = defaultParquetFooterBytes,
): {
  metadata: FileMetaData;
  wire: WireStruct;
  statistics: ParquetPruningStatistics;
} {
  checkReadLimit(
    footer.byteLength, maxFooterBytes, 'Parquet footer', 'bytes',
    'parquetFooterBytes',
  );
  const reader = {
    view: new DataView(footer.buffer, footer.byteOffset, footer.byteLength),
    offset: 0,
  };
  const wire = readCompactStruct(reader);
  if (
    reader.offset !== footer.byteLength &&
    (!authenticated ||
      !footer.subarray(reader.offset).every((byte) => byte === 0))
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected bytes after Parquet footer',
    );
  }
  const version: unknown = wire[FileMetaDataField.version];
  if (typeof version !== 'number' || !Number.isSafeInteger(version)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet footer version');
  }
  const schemaFields = wireStructures(
    wire[FileMetaDataField.schema],
    'schema',
  );
  if (schemaFields.length > maxSchemaElements) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Parquet schema has too many elements',
    );
  }
  const fieldIds = new Set<number>();
  const schema = schemaFields.map((wire, index) => {
    const element = schemaElement(wire);
    const id = element.field_id;
    if (index > 0 && id !== undefined) {
      if (fieldIds.has(id)) {
        throw new IcebergError(
          'CORRUPT_DATA', `Duplicate Parquet field ID ${id}`,
        );
      }
      fieldIds.add(id);
    }
    return element;
  });
  const leaves = schema.filter((element) => element.type);
  const rows = wireStructures(wire[FileMetaDataField.rowGroups], 'row groups');
  const values = keyValues(wire[FileMetaDataField.keyValueMetadata]);
  const groups: ParquetPruningStatistics['groups'] = [];
  const metadata: FileMetaData = {
    version,
    schema,
    num_rows: i64(wire[FileMetaDataField.numRows], 'row count'),
    row_groups: rows.map((group) =>
      rowGroup(group, leaves, includePruning ? groups : undefined,
        includeColumnStatistics),
    ),
    ...(values && { key_value_metadata: values }),
    ...(wire[FileMetaDataField.createdBy] !== undefined && {
      created_by: string(wire[FileMetaDataField.createdBy], 'creator'),
    }),
    metadata_length: footer.byteLength,
  };
  const rawOrders = wireList(wire[FileMetaDataField.columnOrders]);
  const orders = rawOrders?.length === leaves.length ? rawOrders : undefined;
  const hasUnsupportedType = leaves.some(
    (leaf) => leaf.unsupportedLogicalType,
  );
  const typeOrders = orders || hasUnsupportedType
    ? leaves.map((leaf, index) => {
        if (leaf.unsupportedLogicalType) {
          return false;
        }
        if (!orders) {
          return;
        }
        const order = wireStruct(orders[index]);
        return (
          !!order &&
          Object.keys(order).length === 1 &&
          order[ColumnOrderField.typeOrder] !== undefined
        );
      })
    : undefined;
  return { metadata, wire, statistics: { typeOrders, groups } };
}

export interface ParquetFooter {
  suffixOffset: number;
  suffix: Buffer;
  start: number;
  includePruning: boolean;
  metadata: FileMetaData;
  statistics: ParquetPruningStatistics;
}

export function parquetFooterLength(
  bytes: Buffer,
  size: number,
  maxFooterBytes = defaultParquetFooterBytes,
): number {
  if (
    bytes.length < 8 || bytes.subarray(-4).toString('ascii') !== parquetMagic
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet footer magic');
  }
  const length = bytes.readUInt32LE(bytes.length - 8);
  if (length === 0 || length > size - 12) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet footer length');
  }
  checkReadLimit(
    length, maxFooterBytes, 'Parquet footer', 'bytes', 'parquetFooterBytes',
  );
  return length;
}

const boundFields: readonly (
  'legacyMax' | 'legacyMin' | 'maxValue' | 'minValue'
)[] = ['legacyMax', 'legacyMin', 'maxValue', 'minValue'];

/**
 * Small bound views can otherwise keep an entire separately fetched footer
 * alive.
 */
function compactPruningBounds(
  { groups }: ParquetPruningStatistics,
  footerLength: number,
): void {
  let size = 0;
  let foundBounds = false;
  for (const group of groups) {
    for (const stats of group) {
      if (!stats) {
        continue;
      }
      for (const key of boundFields) {
        const bound = stats[key];
        if (!bound) {
          continue;
        }
        foundBounds = true;
        size += bound.byteLength;
      }
    }
  }
  if (!foundBounds || size * 4 >= footerLength) {
    return;
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const group of groups) {
    for (const stats of group) {
      if (!stats) {
        continue;
      }
      for (const key of boundFields) {
        const bound = stats[key];
        if (!bound) {
          continue;
        }
        bytes.set(bound, offset);
        stats[key] = bytes.subarray(offset, offset + bound.byteLength);
        offset += bound.byteLength;
      }
    }
  }
}

export function checkParquetHeader(bytes: Buffer): void {
  if (bytes.subarray(0, 4).toString('ascii') !== parquetMagic) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet file header');
  }
}

export async function readParquetFooter(
  ranges: BufferRangeFile,
  captured?: Buffer,
  footerWindow = parquetFooterReadBytes,
  checkLeading = true,
  includePruning = true,
  maxFooterBytes?: number,
): Promise<ParquetFooter> {
  const footerLimit = parquetFooterLimit(maxFooterBytes);
  if (ranges.size < 12) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet file header');
  }
  const window = Math.min(footerWindow, footerLimit + 8);
  const suffixOffset = Math.max(0, ranges.size - window);
  if (captured?.byteLength === ranges.size) {
    checkParquetHeader(captured);
    const length = parquetFooterLength(captured, ranges.size, footerLimit);
    const start = ranges.size - length - 8;
    // For larger files, retain just the serialized footer.
    const suffix =
      suffixOffset === 0 ? captured : Buffer.allocUnsafeSlow(length + 8);
    if (suffixOffset !== 0) {
      captured.copy(suffix, 0, start);
    }
    const offset = suffixOffset === 0 ? 0 : start;
    return {
      suffixOffset: offset,
      suffix,
      start,
      includePruning,
      ...parseParquetScanFooter(
        suffix.subarray(start - offset, -8), includePruning, footerLimit,
      ),
    };
  }
  let suffix: Buffer;
  if (suffixOffset === 0) {
    suffix = await ranges.read(0, ranges.size);
    checkParquetHeader(suffix);
  } else if (!checkLeading) {
    suffix = await ranges.read(suffixOffset, ranges.size - suffixOffset);
  } else {
    const controller = new AbortController();
    const readHeader = async () =>
      checkParquetHeader(await ranges.read(0, 4, controller.signal));
    const readSuffix = async () =>
      ranges.read(suffixOffset, ranges.size - suffixOffset, controller.signal);
    const header = readHeader();
    const tail = readSuffix().then(
      (value) => ({ value }),
      (error: unknown) => ({ error }),
    );
    try {
      await header;
    } catch (error) {
      controller.abort(error);
      await tail;
      throw error;
    }
    const result = await tail;
    if ('error' in result) {
      throw result.error;
    }
    suffix = result.value;
  }
  const length = parquetFooterLength(suffix, ranges.size, footerLimit);
  const start = ranges.size - length - 8;
  const footer =
    start >= suffixOffset
      ? suffix.subarray(start - suffixOffset)
      : Buffer.concat([await ranges.read(start, suffixOffset - start), suffix]);
  const { metadata, statistics } = parseParquetScanFooter(
    footer.subarray(0, -8), includePruning, footerLimit,
  );
  if (
    start < suffixOffset &&
    length >= 8192 &&
    !metadata.row_groups.some((group) =>
      group.columns.some(
        (column) => column.crypto_metadata || column.encrypted_column_metadata,
      ),
    )
  ) {
    compactPruningBounds(statistics, length);
  }
  if (start < suffixOffset && suffix.buffer.byteLength > suffix.byteLength) {
    suffix = ownParquetRange(suffix);
  }
  return { suffixOffset, suffix, start, includePruning, metadata, statistics };
}
