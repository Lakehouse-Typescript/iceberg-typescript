import { requiredValue } from '../../../required-value.js';
import type { Row } from '../../../rows/index.js';
import { rowTemplate, wideRowFactory } from '../../../rows/wide-row-factory.js';
import type { Field } from '../../../metadata/index.js';
import type {
  NativeStructSlice,
  RowBatchSelector,
  RowBatchAppender,
} from '../../../rows/batches.js';
import type { ColumnData as ParquetChunk } from '../../types.js';
import { runtimeCodeGeneration } from '../../../runtime/codegen.js';
import { object } from '../../../metadata/index.js';
import { parquetPageAt, canonicalParquetSpan } from '../columns/page-values.js';
import { maxGeneratedParquetKeyLength } from '../codegen-limits.js';

export function parquetRowMaterializer(
  names: readonly string[],
  readers: readonly ((row: number) => unknown)[],
  template: Row,
): (row: number) => Row {
  const make = wideRowFactory(names, 'readers');
  if (make) {
    return (row) => make(readers, row);
  }
  const columns = names.map((name, index) => ({ name, read: requiredValue(
    readers[index],
    "parquetRowMaterializer readers reader",
  ) }));
  return (row) => {
    const record = { ...template };
    for (const { name, read } of columns) {
      record[name] = read(row);
    }
    return record;
  };
}

export type ParquetReadColumn = {
  field: Field;
  read: (row: number) => unknown;
  missing?: boolean;
  takeStruct?: (start: number, end: number) => NativeStructSlice | undefined;
} & (
  | { pages: readonly ParquetChunk[]; firstPage: number }
  | { pages?: never; firstPage?: never }
);

type ParquetPairFactory = (
  left: ParquetChunk,
  right: ParquetChunk,
) => (row: number) => Row;
const parquetPairFactories = new Map<string, ParquetPairFactory | undefined>();

function parquetPairFactory(
  names: readonly string[],
): ParquetPairFactory | undefined {
  if (!runtimeCodeGeneration || names.length !== 2) {
    return;
  }
  const key = JSON.stringify(names);
  if (key.length > maxGeneratedParquetKeyLength) {
    return;
  }
  if (parquetPairFactories.has(key)) {
    return parquetPairFactories.get(key);
  }

  // Quoted computed keys preserve own data properties for every Iceberg field
  // name.
  const left = requiredValue(
    JSON.stringify(requiredValue(
    names[0],
    "parquetPairFactory names element",
    )),
    "parquetPairFactory lookup result",
  );
  const right = requiredValue(
    JSON.stringify(requiredValue(
    names[1],
    "parquetPairFactory names element",
    )),
    "parquetPairFactory lookup result",
  );
  let factory: ParquetPairFactory | undefined;
  try {
    const generate = new Function(
      'left',
      'right',
      'const a = left.columnData, b = right.columnData, startA = ' +
        'left.rowStart, startB = right.rowStart;' +
        'return row => ({[' +
        left +
        ']:a[row - startA],[' +
        right +
        ']:b[row - startB]});',
    );
    factory = (left, right) => {
      const generatedReader: unknown = generate(left, right);
      if (typeof generatedReader !== 'function') {
        throw new TypeError(
          'Parquet pair-reader generator returned no function',
        );
      }
      return (row) => object(generatedReader(row), 'Parquet row');
    };
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
  }
  const first = parquetPairFactories.keys().next();
  if (parquetPairFactories.size === 64) {
    parquetPairFactories.delete(requiredValue(
      first.value,
      "parquetPairFactory first.value value",
    ));
  }
  parquetPairFactories.set(key, factory);
  return factory;
}

function parquetSpanMaterializer(
  names: readonly string[],
  pages: readonly ParquetChunk[],
  template: Row,
): (row: number) => Row {
  const start = requiredValue(
    pages[0],
    "parquetSpanMaterializer pages element",
  ).rowStart;
  const make = pages.every((page) => page.rowStart === start)
    ? wideRowFactory(names, 'columns')
    : undefined;
  if (make) {
    const columns = pages.map(({ columnData }) => columnData);
    return (row) => make(columns, row - start);
  }
  if (names.length > 4) {
    const bindings = names.map((name, i) => {
      const { columnData, rowStart } = parquetPageAt(pages, i);
      return { name, columnData, rowStart };
    });
    return (row) => {
      const result: Row = { ...template };
      for (const { name, columnData, rowStart } of bindings) {
        result[name] = columnData[row - rowStart];
      }
      return result;
    };
  }
  const first = requiredValue(
    names[0],
    "parquetSpanMaterializer names element",
  );
  const left = requiredValue(pages[0], "parquetSpanMaterializer pages element");
  const { columnData: a, rowStart: startA } = left;
  if (names.length === 1) {
    return (row) => {
      const result = { ...template };
      result[first] = a[row - startA];
      return result;
    };
  }
  const second = requiredValue(
    names[1],
    "parquetSpanMaterializer names element",
  );
  const right = pages[1];
  const { columnData: b, rowStart: startB } = requiredValue(
    right,
    "parquetSpanMaterializer right value",
  );
  if (names.length === 2) {
    return (row) => {
      const result = { ...template };
      result[first] = a[row - startA];
      result[second] = b[row - startB];
      return result;
    };
  }
  const third = requiredValue(
    names[2],
    "parquetSpanMaterializer names element",
  );
  const thirdPage = pages[2];
  const { columnData: c, rowStart: startC } = requiredValue(
    thirdPage,
    "parquetSpanMaterializer thirdPage value",
  );
  if (names.length === 3) {
    return (row) => {
      const result = { ...template };
      result[first] = a[row - startA];
      result[second] = b[row - startB];
      result[third] = c[row - startC];
      return result;
    };
  }
  const fourth = requiredValue(
    names[3],
    "parquetSpanMaterializer names element",
  );
  const fourthPage = pages[3];
  const { columnData: d, rowStart: startD } = requiredValue(
    fourthPage,
    "parquetSpanMaterializer fourthPage value",
  );
  return (row) => {
    const result = { ...template };
    result[first] = a[row - startA];
    result[second] = b[row - startB];
    result[third] = c[row - startC];
    result[fourth] = d[row - startD];
    return result;
  };
}

export function parquetPageSpans(
  columns: readonly ParquetReadColumn[],
  start: number,
  end: number,
): ((row: number) => { end: number; pages: ParquetChunk[] }) | undefined {
  const cursors: { pages: readonly ParquetChunk[]; index: number }[] = [];
  for (const { field, pages, firstPage } of columns) {
    if (
      !pages ||
      !canonicalParquetSpan(
        field.type, pages, start, end, firstPage, undefined, !field.required,
      )
    ) {
      return;
    }
    cursors.push({ pages, index: firstPage });
  }
  return (row) => {
    let spanEnd = end;
    const pages = cursors.map((cursor) => {
      let page = parquetPageAt(cursor.pages, cursor.index);
      while (page.rowEnd <= row) {
        page = parquetPageAt(cursor.pages, ++cursor.index);
      }
      spanEnd = Math.min(spanEnd, page.rowEnd);
      return page;
    });
    return { end: spanEnd, pages };
  };
}

export function parquetSpans(
  names: readonly string[],
  columns: readonly ParquetReadColumn[],
  start: number,
  end: number,
):
  | ((row: number) => {
      end: number;
      materialize: (row: number) => Row;
    })
  | undefined {
  if (!columns.length) {
    return;
  }
  const nextSpan = parquetPageSpans(columns, start, end);
  if (!nextSpan) {
    return;
  }
  const pairFactory =
    columns.length === 2 ? parquetPairFactory(names) : undefined;
  const template = rowTemplate(names, null);
  return (row) => {
    const span = nextSpan(row);
    const { pages } = span;
    const materialize =
      pairFactory
        ? pairFactory(
          requiredValue(pages[0], "parquetSpans pages element"),
          requiredValue(pages[1], "parquetSpans pages element"),
        )
        : parquetSpanMaterializer(names, pages, template);
    return { end: span.end, materialize };
  };
}

type AppendColumnRows = (
  target: Row[],
  values: ParquetChunk['columnData'] | ((row: number) => unknown),
  start: number, end: number,
) => void;
const columnRowAppenders = new Map<string, AppendColumnRows | undefined>();

function columnRowAppender(
  name: string, readList: boolean,
): AppendColumnRows | undefined {
  if (!runtimeCodeGeneration || name.length > maxGeneratedParquetKeyLength) {
    return;
  }
  const cacheKey = (readList ? 'list:' : 'value:') + name;
  if (columnRowAppenders.has(cacheKey)) {
    return columnRowAppenders.get(cacheKey);
  }
  let append: AppendColumnRows | undefined;
  try {
    // A quoted key lets the engine specialize the object literal. The
    // prototype key uses a computed own property.
    const key = name === '__proto__' ? '["__proto__"]' : JSON.stringify(name);
    const generate = new Function(
      'target', 'values', 'start', 'end',
      'for(let i=start;i<end;i++) target.push({' + key + ':' +
      (readList ? 'values(i)' : 'values[i]') + '});',
    );
    append = (target, values, start, end) => {
      generate(target, values, start, end);
    };
  } catch (error) {
    if (!(error instanceof EvalError)) {
      throw error;
    }
  }
  const oldest = columnRowAppenders.keys().next();
  if (columnRowAppenders.size === 64) {
    columnRowAppenders.delete(requiredValue(
      oldest.value,
      "columnRowAppender oldest.value value",
    ));
  }
  columnRowAppenders.set(cacheKey, append);
  return append;
}

function canonicalIntListPage(
  field: Field, page: ParquetChunk | undefined, start: number, end: number,
): boolean {
  const type = field.type;
  const list = page?.decodedIntList;
  return typeof type !== 'string' && type.type === 'list' &&
    type.element === 'int' && list !== undefined && page !== undefined &&
    page.rowStart <= start && page.rowEnd >= end &&
    list.elementId === type['element-id'] &&
    (!type['element-required'] || list.elementRequired) &&
    (!field.required || list.required);
}

function singleColumnAppender(
  name: string | undefined,
  column: ParquetReadColumn | undefined,
  start: number,
  end: number,
): RowBatchAppender | undefined {
  if (name === undefined || !column?.pages) {
    return;
  }
  const { field, pages, firstPage } = column;
  const page = pages[firstPage];
  const list = canonicalIntListPage(field, page, start, end)
    ? page?.decodedIntList : undefined;
  if (!list && !canonicalParquetSpan(
    field.type, pages, start, end, firstPage, undefined, !field.required,
  )) {
    return;
  }
  const append = columnRowAppender(name, list !== undefined);
  if (!append) {
    return;
  }
  let row = start;
  let index = firstPage;
  return (target, capacity) => {
    const limit = Math.min(end, row + capacity - target.length);
    while (row < limit) {
      const page = parquetPageAt(pages, index);
      const stop = Math.min(limit, page.rowEnd);
      append(
        target, list?.read ?? page.columnData,
        row - page.rowStart, stop - page.rowStart,
      );
      row = stop;
      if (row === page.rowEnd) {
        index++;
      }
    }
    return row === end;
  };
}

export function parquetSpanAppender(
  names: readonly string[],
  columns: readonly ParquetReadColumn[],
  start: number,
  end: number,
  select?: RowBatchSelector,
): RowBatchAppender | undefined {
  if (!select && columns.length === 1) {
    const single = singleColumnAppender(names[0], columns[0], start, end);
    if (single) {
      return single;
    }
  }
  const nextSpan = parquetSpans(names, columns, start, end);
  if (!nextSpan) {
    return;
  }
  let row = start;
  let spanEnd = start;
  let materialize: ReturnType<typeof parquetSpanMaterializer>;
  return (target, capacity) => {
    while (row < end && target.length < capacity) {
      if (row === spanEnd) {
        ({ end: spanEnd, materialize } = nextSpan(row));
      }
      if (select) {
        while (row < spanEnd && target.length < capacity) {
          const offset = row - start;
          const visible = select(materialize(row++), offset);
          if (visible !== undefined) {
            target.push(visible);
          }
        }
      } else {
        const limit = Math.min(spanEnd, row + capacity - target.length);
        for (; row < limit; row++) {
          target.push(materialize(row));
        }
      }
    }
    return row === end;
  };
}
