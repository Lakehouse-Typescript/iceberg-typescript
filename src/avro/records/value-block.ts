import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import type {
  AvroOutputColumn,
  AvroValueCursor,
} from '../container/wire-read.js';
import type {
  IntegerSelection,
  RowBatch,
  RowBatchColumns,
} from '../../rows/batches.js';
import { rowTemplate, wideRowFactory } from '../../rows/wide-row-factory.js';

function bindTargets(
  fields: readonly AvroOutputColumn[],
  targets: readonly unknown[][],
) {
  return fields.map(({ position }, index) => ({
    position,
    target: requiredValue(
      targets[index],
      'Avro target for projected field at index ' + index,
    ),
  }));
}
function match(selection: IntegerSelection): (value: unknown) => boolean {
  return 'members' in selection
    ? (value) =>
        (typeof value === 'number' || typeof value === 'bigint'
          ? selection.members.has(value) !== selection.negated
          : value == null && selection.negated)
    : (value) =>
        (typeof value === 'number' || typeof value === 'bigint') &&
        value >= selection.lower &&
        value < selection.upper;
}
function rowWriter(columns: readonly AvroOutputColumn[]) {
  const [first, second] = columns;
  if (columns.length === 1) {
    return (values: ArrayLike<unknown>): Row => ({
      [requiredValue(
        first,
        'first Avro row-writer column',
      ).name]: values[requiredValue(
        first,
        'first Avro row-writer column position',
      ).position],
    });
  }
  if (columns.length === 2) {
    return (values: ArrayLike<unknown>): Row => ({
      [requiredValue(
        first,
        'first of two Avro row-writer columns',
      ).name]: values[requiredValue(
        first,
        'first Avro row-writer column position',
      ).position],
      [requiredValue(
        second,
        'second of two Avro row-writer columns',
      ).name]: values[requiredValue(
        second,
        'second Avro row-writer column position',
      ).position],
    });
  }
  const names = columns.map(({ name }) => name);
  const wide = wideRowFactory(
    names,
    'values',
    columns.map(({ position }) => position),
  );
  if (wide) {
    return (values: ArrayLike<unknown>) => wide(values, 0);
  }
  const template = rowTemplate(names);
  return (values: ArrayLike<unknown>): Row => {
    const record: Row = { ...template };
    for (const { name, position } of columns) {
      record[name] = values[position];
    }
    return record;
  };
}
function readValueColumns(
  cursor: AvroValueCursor,
  names: readonly string[],
  count: number,
  output: readonly AvroOutputColumn[],
  selectedColumn: (index: number) => AvroOutputColumn,
  mixedIntegers: boolean,
): RowBatchColumns {
  return {
    names,
    rowCount: count,
    finish: cursor.finish,
    ...(cursor.takeNativeColumns && {
      nativeFragments: true,
      takeNativeColumns(length, _buffered, excluded) {
        if (!excluded) {
          return cursor.takeNativeColumns?.(length);
        }
      },
    }),
    appendTo(targets, length, excluded) {
      if (cursor.appendTo) {
        return cursor.appendTo(targets, length, excluded);
      }
      const fields = bindTargets(output, targets);
      const [first, second] = fields;
      if (
        mixedIntegers &&
        !excluded &&
        fields.length === 2 &&
        first &&
        second
      ) {
        for (let row = 0; row < length; row++) {
          cursor.read();
          first.target.push(cursor.values[first.position]);
          second.target.push(cursor.values[second.position]);
        }
        return;
      }
      for (let row = 0; row < length; row++) {
        cursor.read();
        if (!excluded?.[row]) {
          for (const { target, position } of fields) {
            target.push(cursor.values[position]);
          }
        }
      }
    },
    readRow(target) {
      cursor.read();
      let index = 0;
      for (const { position } of output) {
        target[index++] = cursor.values[position];
      }
    },
    selectIntegers(
      selection,
      targets,
      length,
      excluded,
      maxMatches = length,
    ) {
      const field = selectedColumn(selection.index).position;
      const fields = bindTargets(
        selection.outputs.map(selectedColumn),
        targets,
      );
      const accept = match(selection);
      const readSelected = cursor.select?.(field, accept);
      let matches = 0;
      for (let row = 0; row < length; row++) {
        const skip = Boolean(excluded?.[row]) || matches >= maxMatches;
        if (readSelected) {
          if (!readSelected(skip)) {
            continue;
          }
        } else {
          cursor.read();
          if (skip || !accept(cursor.values[field])) {
            continue;
          }
        }
        for (const { target, position } of fields) {
          target.push(cursor.values[position]);
        }
        matches++;
      }
      return matches;
    },
  };
}

export function valueBlock(
  output: readonly AvroOutputColumn[],
  count: number,
  open: (native?: boolean) => AvroValueCursor,
  mixedIntegers = false,
): RowBatch {
  const names = output.map(({ name }) => name);
  function selectedColumn(index: number): AvroOutputColumn {
    const column = output[index];
    if (column === undefined) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        `Unknown Avro output column ${index}`,
      );
    }
    return column;
  }
  let materialize: ReturnType<typeof rowWriter> | undefined;
  const readRows: RowBatch['readRows'] =
    names.length <= 2
      ? (select) => {
          const cursor = open();
          const write = (materialize ??= rowWriter(output));
          let row = 0;
          return (target, capacity) => {
            while (row < count && target.length < capacity) {
              cursor.read();
              const value = write(cursor.values);
              const visible = select ? select(value, row) : value;
              if (visible !== undefined) {
                target.push(visible);
              }
              row++;
            }
            if (row < count || target.length === capacity) {
              return false;
            }
            cursor.finish();
            return true;
          };
        }
      : undefined;
  return {
    rowCount: count,
    ...(readRows && { readRows }),
    selectIntegerRows(selection, exclusions) {
      const accept = match(selection);
      const field = selectedColumn(selection.index).position;
      const write = rowWriter(selection.outputs.map(selectedColumn));
      return {
        *[Symbol.iterator](): Generator<
          Row,
          void,
          unknown
        > {
          const cursor = open();
          const readSelected = cursor.select?.(field, accept);
          for (let start = 0; start < count; start += 4096) {
            const length = Math.min(4096, count - start);
            const excluded = exclusions?.(start, length)?.mask;
            for (let row = 0; row < length; row++) {
              if (readSelected) {
                if (!readSelected(Boolean(excluded?.[row]))) {
                  continue;
                }
              } else {
                cursor.read();
                if (excluded?.[row] || !accept(cursor.values[field])) {
                  continue;
                }
              }
              yield write(cursor.values);
            }
          }
          cursor.finish();
        },
      };
    },
    [Symbol.iterator]() {
      const cursor = open();
      const read =
        cursor.rowReader?.() ??
        (() => {
          const write = (materialize ??= rowWriter(output));
          return () => {
            cursor.read();
            return write(cursor.values);
          };
        })();
      let row = 0;
      return {
        next(): IteratorResult<Row, unknown> {
          try {
            if (row < count) {
              row++;
              return { done: false, value: read() };
            }
            if (row++ === count) {
              cursor.finish();
            }
            return { done: true, value: undefined };
          } catch (error) {
            row = count + 1;
            throw error;
          }
        },
      };
    },
    readColumns(native) {
      return readValueColumns(
        open(native),
        names,
        count,
        output,
        selectedColumn,
        mixedIntegers,
      );
    },
  };
}
