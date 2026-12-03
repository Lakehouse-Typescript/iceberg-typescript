import { requiredValue } from '../../../required-value.js';
import type { Row } from '../../../rows/index.js';
import { rowTemplate } from '../../../rows/wide-row-factory.js';
import type { ColumnData as ParquetChunk } from '../../types.js';
import { runtimeCodeGeneration } from '../../../runtime/codegen.js';
import { IcebergError } from '../../../errors.js';
import { object } from '../../../metadata/index.js';
import type {
  IntegerSelection,
  ColumnExclusions,
  RowBatch,
} from '../../../rows/batches.js';
import type { ParquetReadColumn } from '../values/rows.js';
import {
  canonicalParquetSpan,
  parquetPointReader,
} from '../columns/page-values.js';
import {
  parquetPageSpans,
  parquetRowMaterializer,
} from '../values/rows.js';
import { maxGeneratedParquetKeyLength } from '../codegen-limits.js';

type ParquetFilterMatch = (value: unknown) => boolean;
type ParquetFilteredPair = (
  left: ParquetChunk,
  right: ParquetChunk,
  input: ParquetChunk,
  match: ParquetFilterMatch,
  row: number,
  end: number,
  excluded: Uint8Array | undefined,
  blockStart: number,
) => () => Row | undefined;
const parquetFilteredPairs = new Map<string, ParquetFilteredPair | undefined>();

function parquetFilteredPair(
  names: readonly string[],
  filterOutput: number,
): ParquetFilteredPair | undefined {
  if (!runtimeCodeGeneration || names.length !== 2) {
    return;
  }
  const key = JSON.stringify([names, filterOutput]);
  if (key.length > maxGeneratedParquetKeyLength) {
    return;
  }
  if (parquetFilteredPairs.has(key)) {
    return parquetFilteredPairs.get(key);
  }
  // Reuse the checked filter value when it is also one of the projected fields.
  const left = requiredValue(
    JSON.stringify(requiredValue(
    names[0],
    "parquetFilteredPair names element",
    )),
    "parquetFilteredPair lookup result",
  );
  const right = requiredValue(
    JSON.stringify(requiredValue(
    names[1],
    "parquetFilteredPair names element",
    )),
    "parquetFilteredPair lookup result",
  );
  const a = filterOutput === 0 ? 'value' : 'a[index - startA]';
  const b = filterOutput === 1 ? 'value' : 'b[index - startB]';
  let factory: ParquetFilteredPair | undefined;
  try {
    const generate = new Function(
      'left',
      'right',
      'input',
      'match',
      'row',
      'end',
      'excluded',
      'blockStart',
      'const a = left.columnData, b = right.columnData, values = ' +
        'input.columnData;' +
        ('const startA = left.rowStart, startB = right.rowStart, ' +
          'startInput = input.rowStart;') +
        'return () => { while (row < end) {' +
        'const index = row++; if (excluded?.[index - blockStart]) continue;' +
        ('const value = values[index - startInput]; if (match(value)) ' +
          'return {[') +
        left +
        ']:' +
        a +
        ',[' +
        right +
        ']:' +
        b +
        '};' +
        '} };',
    );
    factory = (...args) => {
      const generatedReader: unknown = generate(...args);
      if (typeof generatedReader !== 'function') {
        throw new TypeError(
          'Parquet pair-reader generator returned no function',
        );
      }
      return () => {
        const row: unknown = generatedReader();
        return row === undefined ? undefined : object(row, 'Parquet row');
      };
    };
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
  }
  const first = parquetFilteredPairs.keys().next();
  if (parquetFilteredPairs.size === 64) {
    parquetFilteredPairs.delete(requiredValue(
      first.value,
      "parquetFilteredPair first.value value",
    ));
  }
  parquetFilteredPairs.set(key, factory);
  return factory;
}

export function parquetInteger(value: unknown): number | bigint {
  if (typeof value !== 'number' && typeof value !== 'bigint') {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet integer page value',
    );
  }
  return value;
}

function openFilteredPair(
  factory: ParquetFilteredPair,
  columns: readonly ParquetReadColumn[],
  selection: IntegerSelection,
  start: number,
  end: number,
  match: ParquetFilterMatch,
  exclusions: ColumnExclusions | undefined,
) {
  const nextSpan = requiredValue(
    parquetPageSpans(columns, start, end),
    "openFilteredPair lookup result",
  );
  const left = requiredValue(
    selection.outputs[0],
    "openFilteredPair outputs field",
  );
  const right = requiredValue(
    selection.outputs[1],
    "openFilteredPair outputs field",
  );
  let row = start;
  let spanEnd = start;
  let blockStart = start;
  let blockEnd = start;
  let excluded: Uint8Array | undefined;
  let pages: ParquetChunk[] = [];
  let next: (() => Row | undefined) | undefined;
  return () => {
    const value = next?.();
    if (value !== undefined) {
      return value;
    }
    while (row < end) {
      if (row === spanEnd) {
        const span = nextSpan(row);
        pages = span.pages;
        spanEnd = span.end;
      }
      if (exclusions && row === blockEnd) {
        blockStart = row;
        blockEnd = Math.min(end, row + 4096);
        excluded = exclusions(row - start, blockEnd - row)?.mask;
      }
      const boundary = exclusions ? Math.min(spanEnd, blockEnd) : spanEnd;
      const a = requiredValue(pages[left], "openFilteredPair pages element");
      const b = requiredValue(pages[right], "openFilteredPair pages element");
      const filterPage = requiredValue(
        pages[selection.index],
        "openFilteredPair pages element",
      );
      next = factory(
        a,
        b,
        filterPage,
        match,
        row,
        boundary,
        excluded,
        blockStart,
      );
      row = boundary;
      const selected = next();
      if (selected !== undefined) {
        return selected;
      }
    }
  };
}

export function integerParquetRows(
  columns: readonly ParquetReadColumn[],
  start: number,
  end: number,
  selection: IntegerSelection,
  exclusions?: ColumnExclusions,
): RowBatch | undefined {
  const filter = columns[selection.index];
  const membership = 'members' in selection;
  if (
    !filter ||
    (filter.field.type !== 'int' &&
      (!membership || filter.field.type !== 'long'))
  ) {
    return;
  }
  // Only skip materializing rows when the pages need no conversions or
  // required-field checks.
  if (
    !columns.every(
      ({ field, pages, firstPage }) =>
        pages &&
        field.type !== 'string' &&
        canonicalParquetSpan(field.type, pages, start, end, firstPage),
    )
  ) {
    return;
  }
  const filterColumn = filter;
  const outputs: ParquetReadColumn[] = [];
  for (const index of selection.outputs) {
    const column = columns[index];
    if (!column) {
      return;
    }
    outputs.push(column);
  }
  const names = outputs.map(({ field }) => field.name);
  const template = rowTemplate(names);
  const match: ParquetFilterMatch = membership
    ? (value) =>
        selection.members.has(parquetInteger(value)) !== selection.negated
    : (value) => {
        const integer = parquetInteger(value);
        return integer >= selection.lower && integer < selection.upper;
      };


  function open() {
    if (names.length === 2) {
      const factory = parquetFilteredPair(
        names,
        selection.outputs.indexOf(selection.index),
      );
      const next = factory && openFilteredPair(
        factory, columns, selection, start, end, match, exclusions,
      );
      if (next) {
        return next;
      }
    }
    const reader = ({ field, read, pages, firstPage }: ParquetReadColumn) =>
      parquetPointReader(field, read, pages, firstPage, start, end);
    const filterValue = reader(filterColumn);
    const materialize = parquetRowMaterializer(
      names,
      outputs.map(reader),
      template,
    );
    let row = start;
    let blockStart = start;
    let blockEnd = start;
    let excluded: Uint8Array | undefined;
    return () => {
      while (row < end) {
        if (exclusions && row === blockEnd) {
          blockStart = row;
          blockEnd = Math.min(end, row + 4096);
          excluded = exclusions(row - start, blockEnd - row)?.mask;
        }
        const index = row++;
        if (!excluded?.[index - blockStart] && match(filterValue(index))) {
          return materialize(index);
        }
      }
    };
  }
  return {
    [Symbol.iterator]() {
      const next = open();
      return {
        next() {
          const value = next();
          return value === undefined
            ? { done: true, value }
            : { done: false, value };
        },
      };
    },
    readRows(select) {
      const next = open();
      let offset = 0;
      return (target, capacity) => {
        while (target.length < capacity) {
          const row = next();
          if (row === undefined) {
            return true;
          }
          const value = select ? select(row, offset++) : row;
          if (value !== undefined) {
            target.push(value);
          }
        }
        return false;
      };
    },
  };
}
