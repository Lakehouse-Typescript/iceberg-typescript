import { IcebergError } from '../../../errors.js';
import type { Schema } from '../../../metadata/index.js';
import { onFileRowCount, type ParquetReadProjection }
  from '../../../io/read/projection.js';
import { fileReadTypeContext } from '../../../io/read/types.js';
import { parquetColumnSizes, parquetRowGroupOffsets } from '../../layout.js';
import {
  markParquetFieldUnavailable,
  parquetFieldIsUnavailable,
  parquetHasFieldIds,
  parquetListElement,
} from '../../schema.js';
import type { FileMetaData, SchemaTree } from '../../types.js';
import {
  storedParquetField,
  storedParquetFieldPath,
  storedParquetType,
  type ParquetFooterLayout,
  type ParquetRowGroup,
} from '../file/layout.js';
import { applyParquetNameMapping } from '../projection/name-mapping.js';
import { validateParquetProjection } from '../projection/types.js';

export function parquetFileRows(
  metadata: FileMetaData,
): Pick<ParquetFooterLayout, 'count' | 'groups'> {
  const count = Number(metadata.num_rows);
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet row count');
  }
  let start = 0;
  const groups = metadata.row_groups.map((group, index) => {
    const length = Number(group.num_rows);
    const entry = { group, index, length, start };
    start += length;
    return entry;
  });
  if (
    groups.some(({ length }) => !Number.isSafeInteger(length) || length < 0) ||
    start !== count
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet row groups');
  }
  validateColumnRanges(metadata);
  return { count, groups };
}

function validateColumnRanges(metadata: FileMetaData): void {
  const files = new Map<string, { start: bigint; end: bigint }[]>();
  for (const group of metadata.row_groups) {
    for (const chunk of group.columns) {
      const column = chunk.meta_data;
      if (!column || column.total_compressed_size === 0n) {
        continue;
      }
      const start = column.dictionary_page_offset || column.data_page_offset;
      const end = start + column.total_compressed_size;
      if (start < 4n || end <= start) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet byte range');
      }
      const path = chunk.file_path ?? '';
      const ranges = files.get(path) ?? [];
      ranges.push({ start, end });
      files.set(path, ranges);
    }
  }
  for (const ranges of files.values()) {
    // Columns are often stored in metadata order, but the format also permits
    // other physical orders.
    if (ranges.some(({ start }, index) =>
      index > 0 && start < (ranges[index - 1]?.start ?? 0n))) {
      ranges.sort((a, b) => {
        if (a.start === b.start) {
          return 0;
        }
        return a.start < b.start ? -1 : 1;
      });
    }
    let previousEnd = 0n;
    for (const { start, end } of ranges) {
      if (start < previousEnd) {
        throw new IcebergError(
          'CORRUPT_DATA', 'Overlapping Parquet column ranges',
        );
      }
      previousEnd = end;
    }
  }
}

export function parquetPrefixGroups(
  { groups, count }: Pick<ParquetFooterLayout, 'count' | 'groups'>,
  prefix: number | undefined,
): ParquetRowGroup[] {
  return prefix === undefined || prefix >= count
    ? groups
    : groups.filter(({ start }) => start < prefix);
}

function markIncompleteParquetContainers(node: SchemaTree): void {
  for (const child of node.children) {
    const annotation = child.element.logical_type?.type ??
      child.element.converted_type;
    if (child.element.field_id !== undefined && annotation === 'LIST') {
      const element = parquetListElement(child);
      if (element && element.element.field_id === undefined) {
        markParquetFieldUnavailable(child);
      }
    } else if (child.element.field_id !== undefined && annotation === 'MAP') {
      const entry = child.children[0];
      if (
        entry?.children.length === 2 &&
        entry.children.some(({ element }) => element.field_id === undefined)
      ) {
        markParquetFieldUnavailable(child);
      }
    }
    markIncompleteParquetContainers(child);
  }
}

export function resolveParquetReadSchema(
  metadata: FileMetaData,
  original: SchemaTree,
  requested: Schema,
  projection: ParquetReadProjection,
): Schema | null {
  if (projection[onFileRowCount]) {
    projection[onFileRowCount](BigInt(parquetFileRows(metadata).count));
  }
  const hasFieldIds = parquetHasFieldIds(metadata.schema);
  if (projection.validateStoredFieldIds) {
    const storedIds = new Set(metadata.schema.slice(1).flatMap(
      ({ field_id: id }) => id === undefined ? [] : [id],
    ));
    projection.validateStoredFieldIds(storedIds);
  }
  if (hasFieldIds) {
    markIncompleteParquetContainers(original);
  } else if (projection.nameMapping) {
    applyParquetNameMapping(
      original,
      projection.nameMapping,
      new Set(),
      projection.identity,
    );
  }
  projection.validateStoredSchema?.(
    (path) => storedParquetField(original, path) !== undefined,
    (path) =>
      storedParquetField(original, path)?.children.map((child) => {
        if (child.element.field_id === undefined) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Missing stored Parquet field ID',
          );
        }
        return child.element.field_id;
      }) ?? [],
    (path) =>
      storedParquetField(original, path)?.element.repetition_type ===
        'REQUIRED',
  );
  const schema = projection.resolveSchema
    ? projection.resolveSchema(
        (path) => storedParquetType(original, path),
        (id) => storedParquetFieldPath(original, id),
      )
    : requested;
  const file = projection[fileReadTypeContext];
  const validation = projection.validationSchema;
  if (validation && validation !== schema) {
    validateParquetProjection(original, validation.fields, file);
  }
  if (schema) {
    validateParquetProjection(original, schema.fields, file);
  }
  return schema;
}

export function reportParquetFileLayout(
  metadata: FileMetaData,
  original: SchemaTree,
  projection: ParquetReadProjection,
): void {
  if (projection.onFileLayout) {
    const fieldIds = new Set<number>();
    const visit = (node: SchemaTree): void => {
      if (parquetFieldIsUnavailable(node)) {
        return;
      }
      if (node.element.field_id !== undefined) {
        fieldIds.add(node.element.field_id);
      }
      node.children.forEach(visit);
    };
    visit(original);
    projection.onFileLayout({
      fieldIds,
      ...(projection.includeColumnSizes !== false && {
        columnSizes: parquetColumnSizes(metadata, original),
      }),
      ...(metadata.row_groups.every((group) => group.columns[0]?.meta_data) && {
        splitOffsets: parquetRowGroupOffsets(metadata),
      }),
    });
  }
}
