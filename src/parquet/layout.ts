import { IcebergError } from '../errors.js';
import type {
  FileMetaData,
  RowGroup,
  SchemaElement,
  SchemaTree,
} from './types.js';
import { parquetSchema } from './schema.js';

export interface ParquetColumnStatistics {
  legacyMax?: Uint8Array;
  legacyMin?: Uint8Array;
  nullCount?: bigint;
  maxValue?: Uint8Array;
  minValue?: Uint8Array;
  nanCount?: bigint;
}

export interface ParquetPruningStatistics {
  typeOrders: (boolean | undefined)[] | undefined;
  groups: (ParquetColumnStatistics | undefined)[][];
}

export function readParquetBound(
  element: SchemaElement,
  bytes: Uint8Array,
): boolean | number | bigint | Uint8Array | undefined {
  const value = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  switch (element.type) {
    case 'BOOLEAN': {
      if (value.length !== 1) {
        return;
      }
      const byte = value.readUInt8(0);
      return byte <= 1 ? byte === 1 : undefined;
    }
    case 'INT32':
      return value.length === 4 ? value.readInt32LE() : undefined;
    case 'INT64':
      return value.length === 8 ? value.readBigInt64LE() : undefined;
    case 'FLOAT':
      return value.length === 4 ? value.readFloatLE() : undefined;
    case 'DOUBLE':
      return value.length === 8 ? value.readDoubleLE() : undefined;
    case 'BYTE_ARRAY':
      return value;
    case 'FIXED_LEN_BYTE_ARRAY':
      return value.length === element.type_length ? value : undefined;
  }
}

export function orderedParquetBounds(
  element: SchemaElement,
  stats: ParquetColumnStatistics,
  order: boolean | undefined,
): [Uint8Array | undefined, Uint8Array | undefined] {
  if (order === false) {
    return [undefined, undefined];
  }
  const signed = element.type === 'INT32' || element.type === 'INT64';
  // Legacy byte-array bounds can use signed byte order.
  return [
    (order ? stats.minValue : undefined) ??
      (signed ? stats.legacyMin : undefined),
    (order ? stats.maxValue : undefined) ??
      (signed ? stats.legacyMax : undefined),
  ];
}

export function parquetFieldName(
  path: readonly SchemaTree[],
): string | undefined {
  if (path.at(-1)?.element.field_id === undefined) {
    return;
  }
  // Iceberg names omit synthetic collection wrappers.
  return path
    .filter((node) => node.element.field_id !== undefined)
    .map((node) => node.element.name)
    .join('.');
}

export function parquetSchemaPaths(
  schema: SchemaElement[],
): Map<string, SchemaTree[]> {
  const root = parquetSchema({ schema });
  const paths = new Map<string, SchemaTree[]>();
  function visit(node: SchemaTree, parents: SchemaTree[]): void {
    const path = [...parents, node];
    if (!node.children.length) {
      paths.set(JSON.stringify(node.path), path);
    }
    for (const child of node.children) {
      visit(child, path);
    }
  }
  visit(root, []);
  return paths;
}

export function parquetColumnSizes(
  metadata: Pick<FileMetaData, 'schema' | 'row_groups'>,
  tree: SchemaTree = parquetSchema(metadata),
): Map<number, bigint> {
  const ids = new Map<string, number>();
  const visit = (node: SchemaTree): void => {
    if (node.children.length === 0 && node.element.field_id !== undefined) {
      ids.set(JSON.stringify(node.path), node.element.field_id);
    }
    node.children.forEach(visit);
  };
  visit(tree);
  const sizes = new Map<number, bigint>();
  for (const group of metadata.row_groups) {
    for (const { meta_data: column } of group.columns) {
      if (!column) {
        continue;
      }
      const id = ids.get(JSON.stringify(column.path_in_schema));
      if (id !== undefined) {
        sizes.set(id, (sizes.get(id) ?? 0n) + column.total_compressed_size);
      }
    }
  }
  return sizes;
}

export function parquetRowGroupOffsets(
  metadata: Pick<FileMetaData, 'row_groups'>,
): bigint[] {
  const offsets = metadata.row_groups.map((group) => {
    const first = group.columns[0]?.meta_data;
    if (!first) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Parquet row group missing column metadata',
      );
    }
    return first.dictionary_page_offset ?? first.data_page_offset;
  });
  return offsets.sort((a, b) => {
    if (a === b) {
      return 0;
    }
    if (a < b) {
      return -1;
    }
    return 1;
  });
}

export function parquetRowGroupMidpoint(group: RowGroup): bigint {
  const first = group.columns[0]?.meta_data;
  const dictionary = first?.dictionary_page_offset;
  let start: bigint | undefined;
  if (first) {
    if (
      dictionary !== undefined &&
      dictionary > 0n &&
      dictionary < first.data_page_offset
    ) {
      start = dictionary;
    } else {
      start = first.data_page_offset;
    }
  } else {
    start = group.file_offset;
  }
  const size =
    group.total_compressed_size ??
    group.columns.reduce((total, { meta_data: column }) => {
      if (!column) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Missing Parquet column size for scan range',
        );
      }
      return total + column.total_compressed_size;
    }, 0n);
  if (start === undefined || start < 4n || size <= 0n) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet row group range');
  }
  return start + size / 2n;
}
