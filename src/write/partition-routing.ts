import {
  type FlatParquetRows,
  reorderedInt32FieldSlots,
} from '../parquet/write/flat-rows.js';
import { IcebergError } from '../errors.js';
import { copyWriteValue } from './copy-row.js';
import { valueForWrite } from '../metadata/field-values.js';
import { partitionReaders } from '../partition/spec.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import { partitionKey } from '../values/index.js';
import { runtimeCodeGeneration } from '../runtime/codegen.js';
import { isRecord, singleTransformSource } from '../metadata/index.js';
import type { Schema, PartitionSpec } from '../metadata/index.js';
import type { Partition } from '../manifests/index.js';
import type { ArrayWriteRun } from './row-input.js';
import { isImmediateRow } from './row-input.js';

type IntRowFallback = (
  row: Record<string, unknown>,
  index: number,
  own: boolean,
  value: unknown,
) => Record<string, unknown>;
type IntRowCapture = (
  row: Record<string, unknown>,
  values: Int32Array,
  hasOwn: typeof Object.hasOwn,
  fallback: IntRowFallback,
) => true | Record<string, unknown> | undefined;
type IntRowRoute = (value: number) => IntPartitionGroup;
export type IntRowCount = (count: number) => number;
type IntRowOther = (
  row: Record<string, unknown>,
  captured?: Record<string, unknown>,
) => boolean;

interface IntRowReader {
  capture: IntRowCapture;
  readArray(
    rows: object[],
    run: ArrayWriteRun,
    values: Int32Array,
    hasOwn: typeof Object.hasOwn,
    fallback: IntRowFallback,
    signal: AbortSignal | undefined,
    route: IntRowRoute,
    count: IntRowCount,
    other: IntRowOther,
  ): void;
}

export interface IntPartitionGroup {
  readonly value: number;
  readonly key: string;
  readonly rows: FlatParquetRows;
}

const intRowReaders = new Map<string, IntRowReader | undefined>();

function reorderedIntRowReader(names: readonly string[]) {
  const fieldSlots = reorderedInt32FieldSlots(names);
  return (
    row: Record<string, unknown>,
    keys: readonly string[],
    values: Int32Array,
  ): ReturnType<IntRowCapture> => {
    const order = fieldSlots(keys);
    if (!order) {
      return;
    }
    for (let position = 0; position < keys.length; position++) {
      const name = keys[position];
      const slot = order[position];
      if (name === undefined || slot === undefined) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Missing integer partition input field',
        );
      }
      const own = position === 0 || Object.hasOwn(row, name);
      const value = own ? row[name] : undefined;
      if (typeof value === 'number' && (value | 0) === value) {
        values[slot] = value;
        continue;
      }
      // Resume the snapshot in property order without reading earlier getters
      // again.
      const snapshot: Record<string, unknown> = { __proto__: null };
      const copies = new Map<object, object>([[row, snapshot]]);
      for (const [index, key] of keys.entries()) {
        if (index < position) {
          snapshot[key] = values[order[index] ?? -1];
        } else if (index === position) {
          if (own) {
            snapshot[key] = copyWriteValue(value, copies);
          }
        } else if (Object.hasOwn(row, key)) {
          snapshot[key] = copyWriteValue(row[key], copies);
        }
      }
      return snapshot;
    }
    return true;
  };
}

function intRowReader(
  names: readonly string[],
  partitionIndex: number,
): IntRowReader | undefined {
  if (!runtimeCodeGeneration || names.length > 8) {
    return;
  }
  const key = JSON.stringify([partitionIndex, names]);
  if (key.length > 2048) {
    return;
  }
  if (intRowReaders.has(key)) {
    return intRowReaders.get(key);
  }
  const fields = names.map((name) => JSON.stringify(name));
  const mismatch = fields
    .map((name, index) => `keys[${index}] !== ${name}`)
    .join(' || ');
  const saved = fields.map((_, index) => `values[${index}] = value${index};`);
  const reads = (onInvalid: (index: number) => string, save: boolean) =>
    fields
      .map(
        (name, index) => `
    const own${index} = ${index === 0 ? 'true' : `hasOwn(row, ${name})`};
    const value${index} = own${index} ? row[${name}] : undefined;
    if (typeof value${index} !== "number" || (value${index} | 0) !== value${
      index}) {
      ${onInvalid(index)}
    }
    ${save ? saved[index] : ''}
  `,
      )
      .join('\n');
  const store = fields
    .map((_, index) => `packed[${index}][slot] = value${index};`)
    .join('\n');
  const matches = `keys.length === ${names.length} && !(${mismatch})`;
  let reader: IntRowReader | undefined;
  try {
    const reorder = reorderedIntRowReader(names);
    const read = new Function(
      'row',
      'values',
      'hasOwn',
      'fallback',
      'reorder',
      `
      const keys = Object.keys(row);
      if (!(${matches})) return reorder(row, keys, values);
      ${reads((index) => `return fallback(row, ${index}, own${index}, value${
        index});`, true)}
      return true;
    `,
    );
    reader = {
      capture(row, values, hasOwn, fallback) {
        const result: unknown = read(row, values, hasOwn, fallback, reorder);
        if (result === true || isRecord(result)) {
          return result;
        }
      },
      readArray: compileIntArrayReader(
        matches, reads, saved, store, partitionIndex, reorder,
      ),
    };
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
  }
  const oldest = intRowReaders.keys().next();
  if (intRowReaders.size === 64 && !oldest.done) {
    intRowReaders.delete(oldest.value);
  }
  intRowReaders.set(key, reader);
  return reader;
}

function compileIntArrayReader(
  matches: string,
  reads: (onInvalid: (index: number) => string, save: boolean) => string,
  saved: readonly string[],
  store: string,
  partitionIndex: number,
  reorder: ReturnType<typeof reorderedIntRowReader>,
): IntRowReader['readArray'] {
  const accept = `if (++added >= limit) { run.full = true; break; } continue;`;
  const readArray = new Function(
    'rows',
    'run',
    'values',
    'hasOwn',
    'fallback',
    'immediate',
    'signal',
    'route',
    'count',
    'other',
    'reorder',
    `
      let next = run.next;
      let group;
      let packed;
      let added = 0;
      let limit = count(0);
      while (next < rows.length) {
        signal?.throwIfAborted();
        const row = rows[next];
        if (!immediate(row)) {
          run.stopped = true;
          run.source = row;
          break;
        }
        next++;
        const keys = Object.keys(row);
        let captured;
        if (${matches}) {
          capture: {
            ${reads(
              (index) => `
              ${saved.slice(0, index).join('\n')}
              captured = fallback(row, ${index}, own${index}, value${index});
              break capture;
            `,
              false,
            )}
            const partition = value${partitionIndex} | 0;
            if (group?.value !== partition) {
              group = route(partition);
              packed = group.rows.writableIntegerColumns;
            }
            const slot = group.rows.length;
            if (packed && slot < packed[0].length) {
              ${store}
              group.rows.length = slot + 1;
            } else {
              ${saved.join('\n')}
              group.rows.pushInt32(values);
              packed = group.rows.writableIntegerColumns;
            }
            ${accept}
          }
        } else {
          captured = reorder(row, keys, values);
          if (captured === true) {
            const partition = values[${partitionIndex}];
            if (group?.value !== partition) group = route(partition);
            group.rows.pushInt32(values);
            packed = group.rows.writableIntegerColumns;
            ${accept}
          }
        }
        count(added);
        added = 0;
        group = undefined;
        if (other(row, captured)) {
          run.full = true;
          break;
        }
        limit = count(0);
      }
      count(added);
      run.next = next;
    `,
  );
  return (
    rows,
    run,
    values,
    hasOwn,
    fallback,
    signal,
    route,
    count,
    other,
  ) => {
    readArray(
      rows,
      run,
      values,
      hasOwn,
      fallback,
      isImmediateRow,
      signal,
      route,
      count,
      other,
      reorder,
    );
  };
}

export function intPartitionInput(schema: Schema, spec: PartitionSpec) {
  const [partition] = spec.fields;
  if (
    !partition ||
    spec.fields.length !== 1 ||
    partition.transform !== 'identity' ||
    !schema.fields.every((field) => field.type === 'int' && field.required)
  ) {
    return;
  }
  const index = schema.fields.findIndex(
    (field) => field.id === singleTransformSource(partition),
  );
  if (index < 0) {
    return;
  }
  const names = schema.fields.map((field) => field.name);
  const values = new Int32Array(names.length);
  const reader = intRowReader(names, index);
  // Keep the values already read if a getter changes the row shape or a value
  // needs validation.
  const fallback: IntRowFallback = (row, failed, own, value) => {
    const snapshot: Record<string, unknown> = { __proto__: null };
    for (const [index, name] of names.entries()) {
      if (index < failed) {
        snapshot[name] = values[index];
      } else if (index === failed) {
        if (own) {
          snapshot[name] = copyWriteValue(value);
        }
      } else if (Object.hasOwn(row, name)) {
        snapshot[name] = copyWriteValue(row[name]);
      }
    }
    return snapshot;
  };
  return {
    values,
    readArray:
      reader &&
      ((
        rows: object[],
        run: ArrayWriteRun,
        signal: AbortSignal | undefined,
        route: IntRowRoute,
        count: IntRowCount,
        other: IntRowOther,
      ): void => {
        reader.readArray(
          rows,
          run,
          values,
          Object.hasOwn,
          fallback,
          signal,
          route,
          count,
          other,
        );
      }),
    partition(value: number): Partition {
      return { [partition.name]: value };
    },
    value(): number {
      return values[index] ?? 0;
    },
    capture(
      row: Record<string, unknown>,
    ): true | Record<string, unknown> | undefined {
      if (reader) {
        return reader.capture(row, values, Object.hasOwn, fallback);
      }
      const keys = Object.keys(row);
      if (keys.length !== names.length) {
        return;
      }
      for (let index = 0; index < names.length; index++) {
        if (keys[index] !== names[index]) {
          return;
        }
      }
      for (const [index, name] of names.entries()) {
        const own = Object.hasOwn(row, name);
        const value = own ? row[name] : undefined;
        if (typeof value !== 'number' || (value | 0) !== value) {
          return fallback(row, index, own, value);
        }
        values[index] = value;
      }
      return true;
    },
  };
}

export function partitionRouter(
  schema: Schema,
  spec: PartitionSpec,
  resolve?: TransformResolver,
) {
  const fields = partitionReaders(schema, spec, valueForWrite, resolve);
  const single = fields.length === 1 ? fields[0] : undefined;
  if (!single) {
    return (row: Record<string, unknown>) => {
      const partition = Object.fromEntries(
        fields.map(({ name, read }) => [name, read(row)]),
      );
      return { partition, key: partitionKey(partition) };
    };
  }
  let last: { value: unknown; partition: Partition; key: string } | undefined;
  return (row: Record<string, unknown>) => {
    const value = single.read(row);
    if (
      last &&
      Object.is(last.value, value) &&
      (value === null || typeof value !== 'object')
    ) {
      return last;
    }
    const partition = { [single.name]: value };
    return (last = { value, partition, key: partitionKey(partition) });
  };
}
