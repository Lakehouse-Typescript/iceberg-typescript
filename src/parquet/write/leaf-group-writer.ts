import { IcebergError } from '../../errors.js';
import {
  parquetByteStreamSplitPrefix,
  parquetByteStreamSplitProperty,
  parquetColumnStatisticsEnabled,
  parquetDeleteEncodingPrefix,
  parquetDictionaryPrefix,
  parquetEncodingPrefix,
} from '../../metadata/column-properties.js';
import { writeParquetColumn } from './column.js';
import type { ParquetColumnCompression } from '../compression.js';
import type { ParquetWriter } from './file-writer.js';
import { parquetCodecs } from '../format.js';
import { parquetFieldName } from '../layout.js';
import { encodeNestedValues } from './nested-values.js';
import type {
  DecodedArray,
  Encoding,
  ParquetType,
  SchemaTree,
} from '../types.js';
import type { WriteSizes } from './size.js';
import type {
  Compressors,
  WrittenColumnChunk,
  WrittenRowGroup,
} from './types.js';

const pageBoundBytes = 64;

function leafPaths(path: SchemaTree[]): SchemaTree[][] {
  const leaf = path.at(-1);
  if (!leaf) {
    throw new IcebergError('INTERNAL_ERROR', 'Empty Parquet schema path');
  }
  const { children } = leaf;
  return children.length
    ? children.flatMap((child) => leafPaths([...path, child]))
    : [path];
}

function parquetColumnEncoding(
  properties: Readonly<Record<string, string>>,
  name: string,
  type: ParquetType | undefined,
  deleteFile: boolean,
): Encoding | undefined {
  const deleteKey = parquetDeleteEncodingPrefix + name;
  const key =
    deleteFile && properties[deleteKey] !== undefined
      ? deleteKey
      : parquetEncodingPrefix + name;
  const value = properties[key];
  if (value === undefined) {
    return;
  }
  const encoding = value.toUpperCase().replaceAll('-', '_');
  const integer = type === 'INT32' || type === 'INT64';
  const fixed = type === 'FIXED_LEN_BYTE_ARRAY';
  switch (encoding) {
    case 'PLAIN':
      return encoding;
    case 'BYTE_STREAM_SPLIT':
      if (integer || fixed || type === 'FLOAT' || type === 'DOUBLE') {
        return encoding;
      }
      break;
    case 'DELTA_BINARY_PACKED':
      if (integer) {
        return encoding;
      }
      break;
    case 'DELTA_LENGTH_BYTE_ARRAY':
      if (type === 'BYTE_ARRAY') {
        return encoding;
      }
      break;
    case 'DELTA_BYTE_ARRAY':
      if (type === 'BYTE_ARRAY' || fixed) {
        return encoding;
      }
      break;
    case 'ALP':
      if (type === 'FLOAT' || type === 'DOUBLE') {
        return encoding;
      }
      break;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Invalid Parquet encoding ${key}=${value} for ${type}`,
  );
}

function useByteStreamSplit(
  name: string | undefined,
  element: SchemaTree['element'],
  properties: Readonly<Record<string, string>>,
  defaultByteStreamSplit: boolean,
): boolean {
  const splitSetting =
    name === undefined
      ? undefined
      : properties[parquetByteStreamSplitPrefix + name];
  const floating = element.type === 'FLOAT' || element.type === 'DOUBLE';
  return splitSetting === undefined
      ? defaultByteStreamSplit && floating
      : splitSetting.toLowerCase() === 'true' &&
        (floating ||
          element.type === 'INT32' ||
          element.type === 'INT64' ||
          element.type === 'FIXED_LEN_BYTE_ARRAY');
}

function isShreddedVariantLeaf(
  root: SchemaTree,
  path: SchemaTree[],
  element: SchemaTree['element'],
  shreddedVariants: ReadonlySet<number>,
): boolean {
  const fieldId = root.element.field_id;
  return fieldId !== undefined &&
    shreddedVariants.has(fieldId) &&
    (element.name === 'typed_value' || element.name === 'value') &&
    path
      .at(-2)
      ?.children.some(
        (child) =>
          child.element.name === 'typed_value' &&
          child.element.type !== undefined,
      ) === true;
}

function planParquetLeaves(
  writer: ParquetWriter,
  tree: SchemaTree,
  sizes: WriteSizes,
  properties: Readonly<Record<string, string>>,
  geospatial: ReadonlySet<number>,
  shreddedVariants: ReadonlySet<number>,
  columnCompression?: ParquetColumnCompression,
) {
  const defaultDictionary = properties['parquet.enable.dictionary'];
  const defaultByteStreamSplit =
    properties[parquetByteStreamSplitProperty]?.toLowerCase() === 'true';
  const compressors: Compressors = {};
  for (const codec of parquetCodecs) {
    const compress = writer.compressors[codec];
    if (compress !== undefined) {
      compressors[codec] = compress;
    }
  }
  const fileCompression = { codec: writer.codec, compressors };
  return new Map(
    tree.children.map((root) => [
      root.element.name,
      leafPaths([tree, root]).map((path) => {
        const schemaPath = path.map((node) => node.element);
        const element = schemaPath.at(-1);
        if (!element) {
          throw new IcebergError('INTERNAL_ERROR', 'Empty Parquet column path');
        }
        const name = parquetFieldName(path);
        const override =
          name === undefined ? undefined : columnCompression?.(name);
        const encoding =
          name === undefined
            ? undefined
            : parquetColumnEncoding(
                properties,
                name,
                element.type,
                sizes.deleteFile,
              );
        const statistics =
          name === undefined ||
          parquetColumnStatisticsEnabled(properties, name);
        const stats =
          statistics &&
          (element.field_id === undefined || !geospatial.has(element.field_id));
        const dictionary =
          (name === undefined
            ? undefined
            : properties[parquetDictionaryPrefix + name]) ?? defaultDictionary;
        const byteStreamSplit = useByteStreamSplit(
          name,
          element,
          properties,
          defaultByteStreamSplit,
        );
        const indexStatistics =
          name !== undefined ||
          (isShreddedVariantLeaf(root, path, element, shreddedVariants) &&
            parquetColumnStatisticsEnabled(properties, root.element.name));
        return {
          path,
          schemaPath,
          element,
          columnName: schemaPath
            .slice(1)
            .map((field) => field.name)
            .join('.'),
          compression: override
            ? {
                codec: override.codec,
                compressors: { ...compressors, ...override.compressors },
              }
            : fileCompression,
          stats,
          byteStreamSplit,
          encoding,
          columnIndex:
            sizes.pageIndexes &&
            stats &&
            indexStatistics &&
            schemaPath.every((field) => field.repetition_type !== 'REPEATED'),
          dictionary:
            dictionary === undefined || dictionary.toLowerCase() === 'true',
        };
      }),
    ]),
  );
}

export function parquetLeafGroupWriter(
  writer: ParquetWriter,
  tree: SchemaTree,
  sizes: WriteSizes,
  properties: Readonly<Record<string, string>>,
  geospatial: ReadonlySet<number>,
  shreddedVariants: ReadonlySet<number>,
  columnCompression?: ParquetColumnCompression,
) {
  const byRoot = planParquetLeaves(
    writer,
    tree,
    sizes,
    properties,
    geospatial,
    shreddedVariants,
    columnCompression,
  );
  const {
    pageSize, maxDecodedPageBytes, maxPageValues, pageRowLimit, pageType,
    dictionarySize,
  } = sizes;

  return (
    columns: { name: string; data: DecodedArray }[],
    count: number,
  ): WrittenRowGroup => {
    const start = writer.writer.offset;
    const chunks: WrittenColumnChunk[] = [];
    for (const column of columns) {
      const leaves = byRoot.get(column.name);
      if (!leaves) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing schema for Parquet column ${column.name}`,
        );
      }
      for (const leaf of leaves) {
        const {
          path,
          schemaPath,
          element,
          columnName,
          stats,
          dictionary,
          columnIndex,
          byteStreamSplit,
          encoding,
          compression,
        } = leaf;
        const pageData = encodeNestedValues(path, column.data);
        const selected = encoding ?? (dictionary ? undefined : 'PLAIN');
        const options = {
          writer: writer.writer,
          column: {
            columnName,
            element,
            schemaPath,
            ...compression,
            stats,
            pageSize,
            maxDecodedPageBytes,
            maxPageValues,
            dictionarySize,
            columnIndex,
            ...(columnIndex && { statisticsTruncateLength: pageBoundBytes }),
            ...(selected && { encoding: selected }),
          },
          pageData,
        };
        const result = writeParquetColumn(
          options,
          pageRowLimit,
          pageType,
          byteStreamSplit && encoding === undefined,
        );
        const index = result.columnIndex;
        if (
          index &&
          (index.min_values.some((value) => value.length > pageBoundBytes) ||
            index.max_values.some((value) => value.length > pageBoundBytes))
        ) {
          // Some binary upper bounds cannot be shortened without understating
          // the maximum.
          delete result.columnIndex;
        }
        chunks.push(result.chunk);
        writer.pendingIndexes.push(result);
      }
    }
    writer.rowCount += BigInt(count);
    const group: WrittenRowGroup = {
      columns: chunks,
      num_rows: BigInt(count),
      total_byte_size: chunks.reduce(
        (size, chunk) => size + chunk.meta_data.total_uncompressed_size,
        0n,
      ),
      total_compressed_size: BigInt(writer.writer.offset - start),
    };
    writer.rowGroups.push(group);
    return group;
  };
}
