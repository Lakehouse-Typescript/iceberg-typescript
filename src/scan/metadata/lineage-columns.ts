import type { LineageFields } from '../../metadata/schema/schema.js';
import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { asLong } from '../../metadata/schema/values.js';
import type { Field } from '../../metadata/index.js';
import type { ExcludedRows, NativeColumnPart, RowBatchColumns }
  from '../../rows/batches.js';

const lowWord = new Uint8Array(Uint32Array.of(1).buffer)[0] === 1 ? 0 : 1;
const highWord = 1 - lowWord;

function inheritedRowIds(
  first: bigint, count: number, excluded?: ExcludedRows,
): BigInt64Array {
  asLong(first, 'inherited row ID');
  asLong(first + BigInt(count - 1), 'inherited row ID');
  // Fill the two words directly to avoid allocating a bigint for every row.
  const values = new BigInt64Array(count - (excluded?.count ?? 0));
  const words = new Uint32Array(values.buffer);
  const low = Number(first & 0xffff_ffffn);
  const high = Number(first >> 32n);
  if (excluded) {
    if (high === 0 && low + count <= 0x1_0000_0000) {
      let destination = 0;
      for (let row = 0; row < count; row++) {
        if (excluded.mask[row]) {
          continue;
        }
        words[2 * destination + lowWord] = low + row;
        destination++;
      }
      return values;
    }
    let destination = 0;
    for (let row = 0; row < count; row++) {
      if (excluded.mask[row]) {
        continue;
      }
      const next = low + row;
      words[2 * destination + lowWord] = next;
      words[2 * destination + highWord] =
        high + (next >= 0x1_0000_0000 ? 1 : 0);
      destination++;
    }
    return values;
  }
  // The untouched high words already contain zero for IDs in this range.
  if (high === 0 && low + count <= 0x1_0000_0000) {
    for (let row = 0; row < count; row++) {
      words[2 * row + lowWord] = low + row;
    }
    return values;
  }
  for (let row = 0; row < count; row++) {
    const next = low + row;
    words[2 * row + lowWord] = next;
    words[2 * row + highWord] = high + (next >= 0x1_0000_0000 ? 1 : 0);
  }
  return values;
}

function lineageValues(
  part: NativeColumnPart | undefined,
  start: bigint,
  count: number,
  label: string,
  increment: boolean,
  excluded?: ExcludedRows,
): BigInt64Array {
  if (part instanceof BigInt64Array) {
    return part;
  }
  if (!Array.isArray(part) || part.length !== count) {
    throw new IcebergError('INTERNAL_ERROR', `Missing values for ${label}`);
  }
  const values = new BigInt64Array(count);
  // Native arrays are compacted, but inherited IDs use file positions.
  let visible = 0;
  const physicalCount = count + (excluded?.count ?? 0);
  for (let row = 0; row < physicalCount; row++) {
    if (excluded?.mask[row]) {
      continue;
    }
    const value = part[visible] ?? (increment ? start + BigInt(row) : start);
    values[visible++] = asLong(value, label);
  }
  return values;
}

/** Fills absent Parquet lineage while the output consumes columns. */
export function lineageColumns(
  source: RowBatchColumns,
  projection: readonly Field[],
  [id, sequence]: LineageFields,
  firstRowId: bigint,
  dataSequence: bigint,
): RowBatchColumns {
  const idIndex = source.names.indexOf(id.name);
  const sequenceIndex = source.names.indexOf(sequence.name);
  const output = projection.map((field) => {
    if (field.id === id.id) {
      return idIndex;
    }
    if (field.id === sequence.id) {
      return sequenceIndex;
    }
    return source.names.indexOf(field.name);
  });
  if (idIndex < 0 || sequenceIndex < 0 || output.includes(-1)) {
    throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet lineage columns');
  }
  const targetOrder = source.names.map((_, index) => output.indexOf(index));
  let nextId = firstRowId;
  const input: unknown[] = [];
  const hiddenIds: unknown[] = [];
  const hiddenValues: unknown[] = [];

  function rowId(value: unknown, inherited: bigint): unknown {
    return value ?? asLong(inherited, 'inherited row ID');
  }

  return {
    names: projection.map(({ name }) => name),
    rowCount: source.rowCount,
    nativeFragments: true,
    takeNativeColumns(count, buffered, excluded) {
      const visible = count - (excluded?.count ?? 0);
      const parts = source.takeNativeColumns?.(count, buffered, excluded,
        (index) => {
          if (index === idIndex) {
            return inheritedRowIds(nextId, count, excluded);
          }
          if (index === sequenceIndex) {
            const value = asLong(dataSequence, sequence.name);
            return new BigInt64Array(visible).fill(value);
          }
        },
      );
      if (!parts) {
        return;
      }
      const ids = lineageValues(
        parts[idIndex], nextId, visible, 'inherited row ID', true, excluded,
      );
      const sequences = lineageValues(
        parts[sequenceIndex], dataSequence, visible, sequence.name, false,
      );
      nextId += BigInt(count);
      parts[idIndex] = ids;
      parts[sequenceIndex] = sequences;
      return output.map((index) => requiredValue(
        parts[index],
        "takeNativeColumns parts element",
      ));
    },
    appendTo(targets, count, excluded) {
      const ordered = targetOrder.map((index, column) =>
        targets[index] ?? (column === idIndex ? hiddenIds : hiddenValues),
      );
      const ids = targets[targetOrder[idIndex] ?? -1] ?? hiddenIds;
      const sequences = targets[targetOrder[sequenceIndex] ?? -1] ??
        hiddenValues;
      let idPosition = ids.length;
      let sequencePosition = sequences.length;
      source.appendTo(ordered, count, excluded);
      for (let offset = 0; offset < count; offset++, nextId++) {
        if (!excluded?.[offset]) {
          ids[idPosition] = rowId(ids[idPosition], nextId);
          sequences[sequencePosition] ??= dataSequence;
          idPosition++;
          sequencePosition++;
        }
      }
      hiddenIds.length = 0;
      hiddenValues.length = 0;
    },
    readRow(target) {
      source.readRow(input);
      input[idIndex] = rowId(input[idIndex], nextId++);
      input[sequenceIndex] ??= dataSequence;
      output.forEach((index, column) => { target[column] = input[index]; });
    },
    finish: () => source.finish?.(),
  };
}
