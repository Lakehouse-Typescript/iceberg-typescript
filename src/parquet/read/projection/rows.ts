import type { Row } from '../../../rows/index.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import { parquetNativeColumns } from '../../../metadata/name-mapping.js';
import type { SchemaTree, ColumnData as ParquetChunk } from '../../types.js';
import type {
  ParquetStructColumns,
  ParquetStruct,
} from '../columns/structs.js';
import type { RowBatch, NativePrimitive } from '../../../rows/batches.js';
import type { Field, IcebergType, Primitive } from '../../../metadata/index.js';
import {
  parquetChildById,
  parquetFieldIsUnavailable,
  parquetPhysicalName,
  parquetListElement,
} from '../../schema.js';
import { missingValue } from '../../../metadata/schema/field-values.js';
import { IcebergError } from '../../../errors.js';
import { rowTemplate, wideRowFactory } from '../../../rows/wide-row-factory.js';
import { validBitmap, copyNullBits } from '../../../rows/validity-bitmap.js';
import { object, isArray } from '../../../metadata/index.js';
import { readFileValue } from '../../../values/file-value.js';
import { parquetVariant } from '../../../variant/shredded.js';
import { parquetPrimitiveReader } from '../values/index.js';
import { projectParquetMap } from '../columns/primitive-maps.js';
import {
  type ParquetValueReader,
  parquetColumnReader,
  firstParquetPage,
  checkedParquetValue,
  parquetChunkColumn,
} from '../columns/page-values.js';
import type { ParquetReadColumn } from '../values/rows.js';
import { copyParquetUtf8 } from '../columns/text.js';
import {
  takeParquetInts,
  takeNullableParquetInts,
} from '../columns/integers.js';
import { parquetChunkRows } from '../file/chunk-rows.js';
import { projectedFileFields } from './files.js';

type ParquetProjection = Pick<
  ParquetReadProjection,
  'identity' | 'tableLocation' | 'retainFileUris' | 'parquetDecimalFields' |
    typeof parquetNativeColumns
> & { aliases: ReadonlyMap<SchemaTree, string> };

export interface ParquetRowProjection {
  row(value: unknown): Row;
  fromChunks(
    chunks: ReadonlyMap<string, ParquetChunk[]>,
    start: number,
    end: number,
    structs?: ParquetStructColumns,
    privateChunks?: boolean,
  ): RowBatch;
}

function parquetFieldReaders(
  source: SchemaTree,
  fields: readonly Field[],
  options: ParquetProjection,
) {
  return fields.map((field) => {
    const from = parquetChildById(source, field.id);
    const name = from && parquetPhysicalName(from, options.aliases);
    let read: ParquetValueReader;
    if (field.type === 'unknown') {
      read = () => null;
    } else if (from) {
      read = parquetValueReader(
        from, field.type, options, false,
        options.parquetDecimalFields?.has(field.id),
      );
    } else {
      read = () => missingValue(field, options);
    }
    return { field, from, name, read };
  });
}

function flattenedStructReader(
  source: SchemaTree,
  field: Field,
  read: ParquetValueReader,
  struct: ParquetStruct,
  chunks: ReadonlyMap<string, ParquetChunk[]>,
  start: number,
  end: number,
  options: ParquetProjection,
): (row: number) => unknown {
  const members = new Map(
    struct.members.map(({ name, column }) => [name, chunks.get(column)]),
  );
  function childReader(
    name: string | undefined,
    convert: ParquetValueReader,
  ): (row: number) => unknown {
    const pages = name === undefined ? undefined : members.get(name);
    return pages
      ? parquetColumnReader(
          pages,
          firstParquetPage(pages, start),
          start,
          end,
          convert,
        )
      : () => convert(undefined);
  }
  const [first] = struct.members;
  if (!first) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Missing physical fields for Parquet struct ${field.name}`,
    );
  }
  const parent = struct.optional
    ? childReader(first.name, (value) => value)
    : undefined;
  if (typeof field.type !== 'string' && field.type.type === 'struct') {
    const children = parquetFieldReaders(
      source,
      field.type.fields,
      options,
    ).map(({ field, name, read }) => ({
      field,
      read: childReader(name, read),
    }));
    const names = children.map(({ field }) => field.name);
    const make = wideRowFactory(names, 'readers');
    if (make) {
      const checked = children.map(
        ({ field, read }) =>
          (row: number) =>
            checkedParquetValue(field, read(row)),
      );
      return (row) => (parent?.(row) === null ? null : make(checked, row));
    }
    const template: Row = rowTemplate(names);
    return (row) => {
      if (parent?.(row) === null) {
        return null;
      }
      const value = { ...template };
      for (const { field, read } of children) {
        value[field.name] = checkedParquetValue(field, read(row));
      }
      return value;
    };
  }
  const raw = struct.members.map(({ name }) => ({
    name,
    read: childReader(name, (value) => value),
  }));
  return (row) =>
    parent?.(row) === null
      ? read(null)
      : read(
          Object.fromEntries(raw.map(({ name, read }) => [name, read(row)])),
        );
}

function packedStructReader(
  source: SchemaTree,
  field: Field,
  struct: ParquetStruct,
  chunks: ReadonlyMap<string, ParquetChunk[]>,
  options: ParquetProjection,
): ParquetReadColumn['takeStruct'] {
  const { type } = field;
  if (
    options[parquetNativeColumns] !== 'nested' ||
    typeof type === 'string' ||
    type.type !== 'struct'
  ) {
    return;
  }
  const bindings = parquetFieldReaders(source, type.fields, options);
  const children: {
    field: Field;
    pages: ParquetChunk[];
    parentAnchor: boolean;
  }[] = [];
  for (const { name, field: child, from } of bindings) {
    const member =
      name === undefined
        ? undefined
        : struct.members.find((member) => member.name === name);
    const pages = member && chunks.get(member.column);
    if (
      !from ||
      !pages?.length ||
      (child.type !== 'int' && child.type !== 'string') ||
      (child.type === 'int' && from.element.type !== 'INT32')
    ) {
      return;
    }
    children.push({
      field: child,
      pages,
      parentAnchor: member === struct.members[0],
    });
  }
  const anchor = children.findIndex((child) => child.parentAnchor);
  if (!children.length || (struct.optional && anchor < 0)) {
    return;
  }
  return (start, end) => {
    const length = end - start;
    const packed: NativePrimitive[] = [];
    for (const { field: child, pages } of children) {
      const required = !struct.optional && child.required;
      const part =
        child.type === 'string'
          ? copyParquetUtf8(pages, start, end, required)
          : (takeParquetInts(pages, start, end, true) ??
            (!required
              ? takeNullableParquetInts(pages, start, end, true)
              : undefined));
      if (!part) {
        return;
      }
      packed.push(part);
    }
    const first = packed[anchor];
    let nullCount = 0;
    let nullBitmap: Uint8Array | undefined;
    if (struct.optional && first && !(first instanceof Int32Array)) {
      if ('spans' in first) {
        let offset = 0;
        for (const { packed, start, end } of first.spans) {
          if (packed.nullBitmap) {
            nullBitmap ??= validBitmap(length);
            nullCount += copyNullBits(
              packed.nullBitmap,
              start,
              end,
              nullBitmap,
              offset,
            );
          }
          offset += end - start;
        }
      } else {
        ({ nullCount, nullBitmap } = first);
      }
      if (field.required && nullCount) {
        return;
      }
    }
    return {
      length,
      struct: packed,
      nullCount,
      ...(nullCount && nullBitmap && { nullBitmap }),
    };
  };
}

function parquetChunkColumns(
  bindings: ReturnType<typeof parquetFieldReaders>,
  options: ParquetProjection,
  chunks: ReadonlyMap<string, ParquetChunk[]>,
  start: number,
  end: number,
  structs?: ParquetStructColumns,
): ParquetReadColumn[] {
  return bindings.map(({ field, from, name, read }) => {
    const struct =
      name === undefined ? undefined : structs?.structs.get(name);
    if (struct && from) {
      const takeStruct = packedStructReader(
        from,
        field,
        struct,
        chunks,
        options,
      );
      if (takeStruct) {
        let materialize: ((row: number) => unknown) | undefined;
        return {
          field,
          takeStruct,
          read: (row) =>
            (materialize ??= flattenedStructReader(
              from,
              field,
              read,
              struct,
              chunks,
              start,
              end,
              options,
            ))(row),
        };
      }
      return {
        field,
        read: flattenedStructReader(
          from,
          field,
          read,
          struct,
          chunks,
          start,
          end,
          options,
        ),
      };
    }
    const pages = name === undefined ? undefined : chunks.get(name);
    return parquetChunkColumn(field, pages, read, start, end, !from);
  });
}

export function parquetRecordReader(
  source: SchemaTree,
  fields: readonly Field[],
  options: ParquetProjection,
): ParquetRowProjection {
  const bindings = parquetFieldReaders(source, fields, options);
  const names = fields.map((field) => field.name);
  const directIntNames =
    bindings.length > 0 &&
    bindings.every(
      ({ field, from, name }) =>
        field.required &&
        field.type === 'int' &&
        from?.element.type === 'INT32' &&
        name !== undefined,
    )
      ? bindings.flatMap(({ name }) => (name === undefined ? [] : [name]))
      : undefined;
  const template: Row = rowTemplate(names);

  return {
    row(value: unknown): Row {
      const row = object(value, 'Parquet row');
      const record = { ...template };
      for (const { field, name, read } of bindings) {
        record[field.name] = checkedParquetValue(
          field,
          read(name === undefined ? undefined : row[name]),
        );
      }
      return record;
    },
    fromChunks(
      chunks: ReadonlyMap<string, ParquetChunk[]>,
      start: number,
      end: number,
      structs?: ParquetStructColumns,
      privateChunks = false,
    ): RowBatch {
      const direct = directIntNames && !structs
        ? { chunks, physicalNames: directIntNames, privateChunks }
        : undefined;
      return parquetChunkRows(
        names,
        template,
        start,
        end,
        () => parquetChunkColumns(
          bindings, options, chunks, start, end, structs,
        ),
        direct,
      );
    },
  };
}

function parquetValueReader(
  source: SchemaTree,
  target: IcebergType,
  options: ParquetProjection,
  required = false,
  unscaled = false,
): ParquetValueReader {
  if (target === 'unknown' && !required) {
    return () => null;
  }
  if (parquetFieldIsUnavailable(source)) {
    return () => {
      if (required) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing required Parquet field ${source.element.name}`,
        );
      }
      return null;
    };
  }
  const file = source.element.logical_type?.type === 'FILE';
  if (target === 'file') {
    const fields = projectedFileFields(source);
    const read = parquetRecordReader(source, fields, options).row;
    return (value) =>
      value == null ? null : readFileValue(
        read(value), options.tableLocation, options.retainFileUris,
      );
  }
  if (file) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Cannot read Parquet FILE as ${typeof target === 'string' ? target
        : target.type}`,
    );
  }
  if (typeof target === 'string') {
    return target === 'variant'
      ? (value) =>
          value == null ? null : parquetVariant(source, value, options.aliases)
      : parquetPrimitiveReader(source.element, target, unscaled);
  }
  let convert: ParquetValueReader | undefined;
  return (value) =>
    value == null
      ? null
      : (convert ??= parquetNestedReader(source, target, options))(value);
}

function parquetNestedReader(
  source: SchemaTree,
  target: Exclude<IcebergType, Primitive>,
  options: ParquetProjection,
): ParquetValueReader {
  if (target.type === 'struct') {
    return parquetRecordReader(source, target.fields, options).row;
  }
  if (target.type === 'list') {
    return parquetListValueReader(source, target, options);
  }
  const entry = source.children[0];
  const key = entry && parquetChildById(entry, target['key-id']);
  const item = entry && parquetChildById(entry, target['value-id']);
  const unavailableItem = entry?.children.some((child) =>
    child.element.field_id === target['value-id'] &&
    parquetFieldIsUnavailable(child),
  ) ?? false;
  if (
    !entry ||
    !key ||
    (!item && (target['value-required'] ||
      (entry.children.length !== 1 && !unavailableItem)))
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet map field IDs');
  }
  const entryName = parquetPhysicalName(entry, options.aliases);
  const keyName = parquetPhysicalName(key, options.aliases);
  const itemName = item && parquetPhysicalName(item, options.aliases);
  const readKey = parquetValueReader(key, target.key, options, true);
  const readItem = item
    ? parquetValueReader(item, target.value, options, target['value-required'])
    : () => null;
  const direct = target.key === 'string' && target.value === 'int' &&
    (key.element.logical_type?.type === 'STRING' ||
      key.element.converted_type === 'UTF8') &&
    item?.element.type === 'INT32' && !item.element.logical_type &&
    !item.element.converted_type &&
    (!target['value-required'] ||
      item.element.repetition_type === 'REQUIRED');
  return projectParquetMap({
    entry: entryName, key: keyName, value: itemName, readKey,
    readValue: readItem,
    valueRequired: target['value-required'], direct,
  });
}

function parquetListValueReader(
  source: SchemaTree,
  target: Extract<IcebergType, { type: 'list' }>,
  options: ParquetProjection,
): ParquetValueReader {
  const element = parquetListElement(source);
  if (element?.element.field_id !== target['element-id']) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet list');
  }
  const leaf = element.element;
  const canonicalInt = target.element === 'int' && leaf.type === 'INT32' &&
    !leaf.logical_type && !leaf.converted_type &&
    (!target['element-required'] || leaf.repetition_type === 'REQUIRED');
  if (canonicalInt) {
    return (value) => {
      if (!isArray(value)) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet list');
      }
      return value.slice();
    };
  }
  const read = parquetValueReader(
    element,
    target.element,
    options,
    target['element-required'],
  );
  return (value) => {
    if (!isArray(value)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet list');
    }
    const items = new Array<unknown>(value.length);
    for (let index = 0; index < value.length; index++) {
      const item = value[index];
      if (item == null && target['element-required']) {
        throw new IcebergError('CORRUPT_DATA', 'Null required list element');
      }
      items[index] = read(item);
    }
    return items;
  };
}
