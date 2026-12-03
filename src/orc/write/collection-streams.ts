import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { jsonDefault } from '../../metadata/schema/field-values.js';
import { fileValue } from '../../values/file-value.js';
import { mapWriteEntries } from '../../values/map-write.js';
import { isArray, object } from '../../metadata/index.js';
import { OrcKind, Stream } from '../schema.js';
import { variantForWrite } from '../../variant/decode.js';
import type { OrcWriteColumn } from './schema.js';
import type { WriteColumnStream } from './scalar-streams.js';
import { orcWriteIntegers } from './wire.js';
import { checkOrcWriteItems } from './limits.js';

function recordValue(
  column: OrcWriteColumn,
  value: unknown,
  names: ReadonlySet<string>,
): Record<string, unknown> {
  const { type, name } = column.field;
  if (type === 'variant') {
    return { ...variantForWrite(value) };
  }
  if (type === 'file') {
    return fileValue(value);
  }
  const record = object(value, `struct ${name}`);
  for (const key of Object.keys(record)) {
    if (!names.has(key)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown field ${key}`);
    }
  }
  for (const field of column.fields) {
    if (
      field.type === 'unknown' &&
      Object.hasOwn(record, field.name) &&
      record[field.name] != null
    ) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `No non-null value supported for ${field.name}`,
      );
    }
  }
  return record;
}

export function writeCollectionColumn(
  column: OrcWriteColumn,
  nonnull: readonly unknown[],
  stream: WriteColumnStream,
  writeColumn: (column: OrcWriteColumn, values: readonly unknown[]) => void,
): void {
  const { kind, field, children } = column;
  switch (kind) {
    case OrcKind.Struct: {
      const names = new Set(column.fields.map((child) => child.name));
      const rows = nonnull.map((value) => recordValue(column, value, names));
      for (const child of children) {
        const { name, type } = child.field;
        writeColumn(
          child,
          rows.map((row) =>
            Object.hasOwn(row, name)
              ? row[name]
              : jsonDefault(
                  type,
                  child.field['write-default'],
                  'write-default',
                ),
          ),
        );
      }
      break;
    }
    case OrcKind.List: {
      const element = requiredValue(
        children[0],
        "writeCollectionColumn children element",
      );
      const lengths: bigint[] = [];
      const elements: unknown[] = [];
      for (const items of nonnull) {
        if (!isArray(items)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected a list for ${field.name}`,
          );
        }
        checkOrcWriteItems(elements.length + items.length);
        lengths.push(BigInt(items.length));
        for (const item of items) {
          elements.push(item);
        }
      }
      stream(Stream.Length, orcWriteIntegers(lengths, false));
      writeColumn(element, elements);
      break;
    }
    case OrcKind.Map: {
      const key = requiredValue(
        children[0],
        "writeCollectionColumn children element",
      );
      const item = requiredValue(
        children[1],
        "writeCollectionColumn children element",
      );
      const keys: unknown[] = [];
      const entries: unknown[] = [];
      const lengths: bigint[] = [];
      for (const value of nonnull) {
        const pairs = mapWriteEntries(value, key.field.type);
        if (!pairs) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected a Map or key/value pairs for ${field.name}`,
          );
        }
        const start = keys.length;
        for (const [key, entry] of pairs) {
          checkOrcWriteItems(keys.length + 1);
          keys.push(key);
          entries.push(entry);
        }
        lengths.push(BigInt(keys.length - start));
      }
      stream(Stream.Length, orcWriteIntegers(lengths, false));
      writeColumn(key, keys);
      writeColumn(item, entries);
      break;
    }
    default:
      throw new IcebergError(
        'INTERNAL_ERROR', 'Expected an ORC collection column',
      );
  }
}
