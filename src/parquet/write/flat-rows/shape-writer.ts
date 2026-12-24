import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { jsonDefault } from '../../../metadata/schema/field-values.js';
import { runtimeCodeGeneration } from '../../../runtime/codegen.js';
import type { Row } from '../../../rows/index.js';
import { decimalValue, primitiveValue } from '../../../values/index.js';
import { copyWriteValue } from '../../../write/rows/copy.js';
import {
  arrayReaderBody, packedReaderBody, scalarRowCode,
} from './shape-code.js';
import type {
  FlatArrayRun, FlatColumn, PackedColumns, ShapeWriter,
} from './types.js';

const shapeWriters = new Map<string, ShapeWriter | undefined>();
export const wellFormed = String.prototype.isWellFormed;

export function normalizedValue(
  field: FlatColumn['field'],
  data: readonly unknown[],
  index: number,
  stored: unknown,
): unknown {
  const value =
    stored !== undefined || Object.hasOwn(data, index)
      ? stored
      : jsonDefault(field.type, field['write-default'], 'write-default');
  if (value == null && field.required) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Missing required field ${field.name}`,
    );
  }
  if (value == null) {return null;}
  // Parquet encodes the unscaled coefficient even when the input is text.
  return field.type.startsWith('decimal(')
    ? decimalValue(field.type, value)
    : primitiveValue(field.type, value);
}
function finishPackedRow(
  columns: readonly FlatColumn[],
  run: FlatArrayRun,
  failed: NonNullable<FlatArrayRun['failed']>,
): void {
  const { row, position, order, own, value } = failed;
  const index = run.length;
  let copies: Map<object, object> | undefined;
  for (let slot = position; slot < columns.length; slot++) {
    const target = requiredValue(
      columns[order ? requiredValue(
      order[slot],
      "finishPackedRow order element",
      ) : slot],
      "finishPackedRow columns column",
    );
    const { field, data } = target;
    if (!(slot === position ? own : Object.hasOwn(row, field.name))) {
      delete data[index];
      continue;
    }
    let stored = slot === position ? value : row[field.name];
    if (typeof stored === 'string') {
      run.stringBytes += stored.length * 2;
    } else if (stored !== null && typeof stored === 'object') {
      copies ??= new Map([[row, { __proto__: null }]]);
      stored = copyWriteValue(stored, copies);
    } else if (typeof stored === 'function' || typeof stored === 'symbol') {
      stored = copyWriteValue(stored);
    }
    data[index] = stored;
  }
  run.fullyChecked = false;
  run.next++;
  run.length++;
  delete run.failed;
}

/**
 * Resolves an exact set of enumerable field names before any row getters are
 * called.
 */
export function reorderedInt32FieldSlots(fieldNames: readonly string[]) {
  let slots: ReadonlyMap<string, number> | undefined;
  let last: { keys: readonly string[]; order: readonly number[] } | undefined;
  return (keys: readonly string[]): readonly number[] | undefined => {
    if (keys.length !== fieldNames.length) {
      return;
    }
    const previous = last;
    if (
      previous &&
      keys.every((key, position) => key === previous.keys[position])
    ) {
      return previous.order;
    }
    slots ??= new Map(fieldNames.map((name, position) => [name, position]));
    const order: number[] = [];
    for (const key of keys) {
      const position = slots.get(key);
      if (position === undefined) {
        return;
      }
      order.push(position);
    }
    last = { keys, order };
    return order;
  };
}

function reorderedPackedReader(fieldNames: readonly string[]) {
  const fieldSlots = reorderedInt32FieldSlots(fieldNames);
  return (
    row: Row,
    keys: readonly string[],
    packed: PackedColumns,
    index: number,
    run: FlatArrayRun,
  ): boolean => {
    const order = fieldSlots(keys);
    if (!order) {
      return false;
    }
    for (let position = 0; position < keys.length; position++) {
      const key = requiredValue(
        keys[position],
        "reorderedPackedReader keys element",
      );
      const data = requiredValue(
        packed[requiredValue(
        order[position],
        "reorderedPackedReader order element",
        )],
        "reorderedPackedReader packed element",
      );
      const own = position === 0 || Object.hasOwn(row, key);
      const value = own ? row[key] : undefined;
      if (typeof value !== 'number' || (value | 0) !== value) {
        run.failed = { row, position, order, own, value };
        return false;
      }
      data[index] = value;
    }
    return true;
  };
}

export function shapeWriter(
  columns: readonly FlatColumn[],
): ShapeWriter | undefined {
  const columnCount = columns.length;
  if (!runtimeCodeGeneration || columnCount > 8) {
    return;
  }
  const fieldNames = columns.map(({ field }) => field.name);
  const key = JSON.stringify(
    columns.map(({ field }) => [field.name, field.type]),
  );
  if (key.length > 2048) {
    return;
  }
  if (shapeWriters.has(key)) {
    return shapeWriters.get(key);
  }
  let writer: ShapeWriter | undefined;
  try {
    writer = createShapeWriter(columns, fieldNames);
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
  }
  const oldest = shapeWriters.keys().next();
  if (shapeWriters.size === 64) {
    shapeWriters.delete(requiredValue(
      oldest.value,
      "shapeWriter oldest.value value",
    ));
  }
  shapeWriters.set(key, writer);
  return writer;
}

function createShapeWriter(
  columns: readonly FlatColumn[],
  fieldNames: readonly string[],
): ShapeWriter {
  const names = fieldNames.map((name) => JSON.stringify(name));
  const code = scalarRowCode(columns, names);
  const { mismatch, reads, targets, requirements, conversions } = code;
  const packedBody = packedReaderBody(names, mismatch);
  const arrayBody = arrayReaderBody(columns.length, code);
  const append = new Function(
    'row',
    'keys',
    'columns',
    'index',
    'hasOwn',
    'copy',
    'wellFormed',
    `
    if (keys.length !== ${columns.length} || ${mismatch}) return;
    ${targets}
    ${requirements}
    let copies;
    let checked = true;
    let stringBytes = 0;
    ${reads}
    return checked ? stringBytes : -stringBytes - 1;
  `,
  );
  const normalize = new Function(
    'columns',
    'length',
    'normalizeValue',
    `
    ${targets}
    for (let index = 0; index < length; index++) {
      ${conversions}
    }
  `,
  );
  return {
    append(row, keys, target, index) {
      const bytes: unknown = append(
        row,
        keys,
        target,
        index,
        Object.hasOwn,
        copyWriteValue,
        wellFormed,
      );
      if (typeof bytes === 'number') {
        return bytes;
      }
    },
    normalize(target, length) {
      normalize(target, length, normalizedValue);
    },
    readArray: createArrayReader(fieldNames, packedBody, arrayBody),
  };
}

function createArrayReader(
  fieldNames: readonly string[],
  packedBody: string,
  arrayBody: string,
): ShapeWriter['readArray'] {
  const columnCount = fieldNames.length;
  let readArray: Function | undefined;
  let readPackedArray: Function | undefined;
  let captureReordered: ReturnType<typeof reorderedPackedReader> | undefined;
  return (
    rows,
    target,
    run,
    maxRows,
    maxBytes,
    immediate,
    signal,
    packed,
    restore,
  ) => {
    if (packed) {
      if (!readPackedArray) {
        readPackedArray = new Function(
          'rows',
          'run',
          'maxRows',
          'maxBytes',
          'immediate',
          'signal',
          'hasOwn',
          'packed',
          'captureReordered',
          packedBody,
        );
        if (columnCount !== 2) {
          captureReordered = reorderedPackedReader(fieldNames);
        }
      }
      readPackedArray(
        rows,
        run,
        maxRows,
        maxBytes,
        immediate,
        signal,
        Object.hasOwn,
        packed,
        captureReordered,
      );
      if (run.failed) {
        // Keep the part of the current row that was already read before
        // resuming with ordinary arrays.
        restore(run.length + 1);
        finishPackedRow(target, run, run.failed);
        run.full =
          run.length >= maxRows ||
          run.length * columnCount * 8 + run.stringBytes >= maxBytes;
      } else {
        if (run.stopped || run.full || run.next >= rows.length) {
          return;
        }
        restore(run.length);
      }
    }
    if (run.full) {
      return;
    }
    readArray ??= new Function(
      'rows',
      'columns',
      'run',
      'maxRows',
      'maxBytes',
      'immediate',
      'signal',
      'hasOwn',
      'copy',
      'wellFormed',
      arrayBody,
    );
    readArray(
      rows,
      target,
      run,
      maxRows,
      maxBytes,
      immediate,
      signal,
      Object.hasOwn,
      copyWriteValue,
      wellFormed,
    );
  };
}
