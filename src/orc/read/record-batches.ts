import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import type {
  RowBatch,
  NativeColumnPart,
  RowBatchColumns,
} from '../../rows/batches.js';
import { IcebergError } from '../../errors.js';
import { Stream, streamKey } from '../schema.js';
import type { Field } from '../../metadata/index.js';
import type { OrcReadProjection } from '../../io/read/projection.js';
import { missingValue } from '../../metadata/schema/field-values.js';
import { rowTemplate, wideRowFactory } from '../../rows/wide-row-factory.js';
import { packOrcDictionary, orcTextSlice } from './column-cache.js';
import type { OrcColumnStreams } from './column-streams.js';
import type { ReadOrcColumn } from './native-columns.js';
import { cachedColumn, packedStruct } from './native-columns.js';
import { packedText } from './packed-text.js';

export type OrcRecordBatch = RowBatch & Required<Pick<RowBatch, 'readRows'>>;

type OrcColumnValues = readonly unknown[] | Int32Array;

interface OrcColumnBinding {
  name: string;
  values: OrcColumnValues;
  native: ((start: number, end: number) => NativeColumnPart) | undefined;
}

function bindRecordColumns(
  input: OrcColumnStreams,
  readColumn: ReadOrcColumn,
  id: number,
  fields: readonly Field[],
  count: number,
  projection: OrcReadProjection,
): OrcColumnBinding[] {
  const children = input.structColumns(id);
  return fields.map((field) => {
    const column = children.get(field.id);
    const read = () => {
      let values: readonly unknown[] | Int32Array<ArrayBufferLike>;
      if (field.type === 'unknown') {
        values = Array<null>(count).fill(null);
      } else if (column === undefined) {
        values = Array.from({ length: count }, () =>
          missingValue(field, projection),
        );
      } else {
        values = cachedColumn(
          input, readColumn, column, field.type, count, projection,
        );
      }
      if (
        field.required &&
        (field.type === 'unknown' ||
          column === undefined ||
          input.streams.has(streamKey(column, Stream.Present))) &&
        !input.isMasked(column) &&
        values.some((value) => value == null)
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing required field ${field.name} (ID ${field.id})`,
        );
      }
      return values;
    };
    let native:
      ((start: number, end: number) => NativeColumnPart) | undefined;
    if (projection.orcNativeColumns && column !== undefined) {
      if (field.type === 'string') {
        const text = packedText(input, column, count);
        if (text) {
          if (field.required && text.nullCount) {
            throw new IcebergError(
              'CORRUPT_DATA',
              `Missing required field ${field.name} (ID ${field.id})`,
            );
          }
          native =
            'indexes' in text
              ? (start, end) => {
                  const packed = packOrcDictionary(text, start, end);
                  return {
                    length: end - start,
                    spans: [
                      { packed, start: 0, end: packed.length, owned: true },
                    ],
                  };
                }
              : (start, end) => orcTextSlice(text, start, end);
        }
      } else {
        native = packedStruct(
          input, readColumn, column, field, count, projection,
        );
      }
    }
    if (!native) {
      return { name: field.name, values: read(), native: undefined };
    }
    let values: ReturnType<typeof read> | undefined;
    return {
      name: field.name,
      get values() {
        return (values ??= read());
      },
      native,
    };
  });
}

function appendOrcColumns(
  columns: readonly OrcColumnValues[],
  targets: readonly unknown[][],
  offset: number,
  limit: number,
  excluded: Uint8Array | undefined,
): void {
  for (const [column, values] of columns.entries()) {
    const target = requiredValue(
      targets[column],
      "appendOrcColumns targets element",
    );
    if (!excluded) {
      for (let index = offset; index < limit; index++) {
        target.push(values[index]);
      }
    } else {
      for (let index = offset; index < limit; index++) {
        if (!excluded[index - offset]) {
          target.push(values[index]);
        }
      }
    }
  }
}

function readRecordColumns(
  fields: readonly Field[],
  names: readonly string[],
  bindings: readonly OrcColumnBinding[],
  getColumns: () => readonly OrcColumnValues[],
  start: number,
  end: number,
  plainNative: boolean | undefined,
): RowBatchColumns {
  let offset = start;
  const packed =
    plainNative &&
    bindings.some(
      (binding) => binding.native || binding.values instanceof Int32Array,
    );
  return {
    names,
    rowCount: end - start,
    ...(packed && { nativeFragments: true }),
    takeNativeColumns(length, buffered, excluded) {
      if (!packed || excluded) {
        return;
      }
      const limit = offset + length;
      // Arrow copies buffered fragments when it assembles the batch.
      const values = bindings.map((binding) => {
        if (binding.native) {
          return binding.native(offset, limit);
        }
        const column = binding.values;
        return column instanceof Int32Array && buffered
          ? column.subarray(offset, limit)
          : column.slice(offset, limit);
      });
      offset = limit;
      return values;
    },
    selectIntegers(
      selection,
      targets,
      length,
      excluded,
      maxMatches = length,
    ) {
      if (
        !('lower' in selection) ||
        fields[selection.index]?.type !== 'int'
      ) {
        return;
      }
      const source = requiredValue(
        bindings[selection.index],
        "selectIntegers bindings element",
      ).values;
      const outputs = targets.map((target, slot) => {
        const index = requiredValue(
          selection.outputs[slot],
          "selectIntegers outputs field",
        );
        const values = requiredValue(
          bindings[index],
          "selectIntegers bindings element",
        ).values;
        return { target, values };
      });
      const { lower, upper } = selection;
      const limit = offset + length;
      let matched = 0;
      for (let row = offset; row < limit; row++) {
        const value = source[row];
        if (
          excluded?.[row - offset] ||
          typeof value !== 'number' ||
          !(value >= lower && value < upper)
        ) {
          continue;
        }
        for (const { target, values } of outputs) {
          target.push(values[row]);
        }
        if (++matched === maxMatches) {
          break;
        }
      }
      offset = limit;
      return matched;
    },
    takeColumns(length) {
      const limit = offset + length;
      const values = getColumns().map((column) =>
        column instanceof Int32Array
          ? Array.from(column.subarray(offset, limit))
          : column.slice(offset, limit),
      );
      offset = limit;
      return values;
    },
    appendTo(targets, length, excluded) {
      const limit = offset + length;
      appendOrcColumns(getColumns(), targets, offset, limit, excluded);
      offset = limit;
    },
    readRow(target) {
      let index = 0;
      for (const values of getColumns()) {
        target[index++] = values[offset];
      }
      offset++;
    },
  };
}

export function recordBatches(
  input: OrcColumnStreams,
  readColumn: ReadOrcColumn,
  id: number,
  fields: Field[],
  count: number,
  projection: OrcReadProjection,
): (start?: number, end?: number) => OrcRecordBatch {
  const bindings = bindRecordColumns(
    input, readColumn, id, fields, count, projection,
  );
  const names = bindings.map((binding) => binding.name);
  let columns: (readonly unknown[] | Int32Array)[] | undefined;
  const getColumns = () =>
    (columns ??= bindings.map((binding) => binding.values));
  function materializer(): (index: number) => Row {
    const columns = getColumns();
    const make = wideRowFactory(names, 'columns');
    if (make) {
      return (index) => make(columns, index);
    }
    if (bindings.length === 1) {
      const { name, values } = requiredValue(
        bindings[0],
        "materializer bindings element",
      );
      return (index) => ({ [name]: values[index] });
    }
    if (bindings.length === 2) {
      const left = requiredValue(bindings[0], "materializer bindings element");
      const right = requiredValue(bindings[1], "materializer bindings element");
      return (index) => ({
        [left.name]: left.values[index],
        [right.name]: right.values[index],
      });
    }
    const template = rowTemplate(names);
    return (index) => {
      const row: Row = { ...template };
      for (const { name, values } of bindings) {
        row[name] = values[index];
      }
      return row;
    };
  }
  let writeRow: ReturnType<typeof materializer> | undefined;
  return (start = 0, end = count) => ({
    rowCount: end - start,
    [Symbol.iterator]() {
      const rowAt = (writeRow ??= materializer());
      let index = start;
      return {
        next(): IteratorResult<Row, unknown> {
          return index < end
            ? { done: false, value: rowAt(index++) }
            : { done: true, value: undefined };
        },
      };
    },
    readRows(select) {
      const rowAt = (writeRow ??= materializer());
      let index = start;
      if (select) {
        return (target, capacity) => {
          while (index < end && target.length < capacity) {
            const visible = select(rowAt(index), index - start);
            if (visible !== undefined) {
              target.push(visible);
            }
            index++;
          }
          return index === end;
        };
      }
      return (target, capacity) => {
        const stop = Math.min(end, index + capacity - target.length);
        for (; index < stop; index++) {
          target.push(rowAt(index));
        }
        return index === end;
      };
    },
    readColumns(plainNative) {
      return readRecordColumns(
        fields, names, bindings, getColumns, start, end, plainNative,
      );
    },
  });
}
