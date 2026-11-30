import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import { parquetListElement } from '../schema.js';
import { indexParquetLists } from './primitive-lists.js';
import { materializeParquetMaps } from './primitive-maps.js';
import type { ColumnData, SchemaElement, SchemaTree } from '../types.js';
import type { ParquetLevelPage, ParquetLevels } from './pages.js';
import type { PageRanges } from '../page-index.js';

export interface ParquetNestedField extends ParquetLevels {
  element: SchemaElement;
  path: string[];
  children: ParquetNestedField[];
  firstLeaf: number;
  leafEnd: number;
}

export function planParquetNestedField(root: SchemaTree) {
  const leaves: ParquetNestedField[] = [];
  function visit(
    node: SchemaTree,
    definition: number,
    repetition: number,
  ): ParquetNestedField {
    const { element, path } = node;
    const repeated = element.repetition_type === 'REPEATED';
    definition += Number(repeated || element.repetition_type === 'OPTIONAL');
    repetition += Number(repeated);
    const firstLeaf = leaves.length;
    const children = node.children.map((child) =>
      visit(child, definition, repetition),
    );
    const field = {
      element,
      path,
      children,
      definition,
      repetition,
      firstLeaf,
      leafEnd: leaves.length + Number(!children.length),
    };
    if (!children.length) {
      leaves.push(field);
    }
    return field;
  }
  return { root: visit(root, 0, 0), leaves };
}

export interface ParquetLevelSegment {
  rowStart: number;
  rowEnd: number;
  pages: ParquetLevelPage[];
}

class LeafCursor {
  private segment = -1;
  private pageIndex = 0;
  private index = 0;
  private value = 0;
  private row = -1;
  private page: ParquetLevelPage | undefined;

  constructor(
    private readonly segments: readonly ParquetLevelSegment[],
    private readonly maximum: number,
  ) {}

  get definition(): number {
    return this.page
      ? (this.page.definitions?.[this.index] ?? this.maximum)
      : -1;
  }

  get repetition(): number {
    return this.page ? (this.page.repetitions?.[this.index] ?? 0) : -1;
  }

  shortListLength(): number | undefined {
    const page = this.page;
    if (!page?.repetitions) {
      return;
    }
    // Size short lists when the next row starts on this page. A longer list
    // or one continuing across pages grows as its values are consumed.
    const end = Math.min(page.count, this.index + 17);
    for (let next = this.index + 1; next < end; next++) {
      if (page.repetitions[next] === 0) {
        return next - this.index;
      }
    }
  }

  take(): unknown {
    const page = this.page;
    if (!page) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected end of Parquet nested values',
      );
    }
    const result =
      (page.definitions?.[this.index] ?? this.maximum) === this.maximum
        ? page.values[this.value++]
        : undefined;
    if (++this.index === page.count) {
      this.page = this.segments[this.segment]?.pages[++this.pageIndex];
      this.index = 0;
      this.value = 0;
    }
    return result;
  }

  seek(row: number): void {
    if (this.row === row && this.page) {
      if (this.repetition !== 0) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet nested row start',
        );
      }
      return;
    }
    let segment = this.segments[this.segment];
    while (!segment || row >= segment.rowEnd) {
      segment = this.segments[++this.segment];
      if (!segment) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Missing Parquet nested row range',
        );
      }
      this.pageIndex = this.index = this.value = 0;
      this.page = segment.pages[0];
      this.row = segment.rowStart;
    }
    if (this.row > row) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing Parquet nested row range',
      );
    }
    while (this.row < row) {
      this.take();
      while (this.repetition > 0) {
        this.take();
      }
      this.row++;
    }
    if (this.repetition !== 0) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet nested row start',
      );
    }
  }

  finishRow(): void {
    if (this.repetition > 0) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Inconsistent Parquet row repetition levels',
      );
    }
    this.row++;
  }
}

function leafAt(cursors: readonly LeafCursor[], index: number): LeafCursor {
  const cursor = cursors[index];
  if (!cursor) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      'Missing Parquet nested column cursor',
    );
  }
  return cursor;
}

function present(
  field: ParquetNestedField,
  cursors: readonly LeafCursor[],
): boolean {
  const { firstLeaf, leafEnd, definition } = field;
  const exists = leafAt(cursors, firstLeaf).definition >= definition;
  for (let leaf = firstLeaf; leaf < leafEnd; leaf++) {
    const cursor = leafAt(cursors, leaf);
    if (
      exists
        ? cursor.definition < definition
        : cursor.definition !== definition - 1
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Inconsistent Parquet definition levels',
      );
    }
    if (!exists) {
      cursor.take();
    }
  }
  return exists;
}

function continuesRepeatedField(
  field: ParquetNestedField,
  cursors: readonly LeafCursor[],
): boolean {
  // A segment can end at this row boundary in only one leaf.
  const level = Math.max(0, leafAt(cursors, field.firstLeaf).repetition);
  if (level > field.repetition) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid Parquet repeated item boundary',
    );
  }
  for (let leaf = field.firstLeaf + 1; leaf < field.leafEnd; leaf++) {
    if (Math.max(0, leafAt(cursors, leaf).repetition) !== level) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Inconsistent Parquet repetition levels',
      );
    }
  }
  return level === field.repetition;
}

function value(
  field: ParquetNestedField,
  cursors: readonly LeafCursor[],
): unknown {
  const { element, children } = field;
  if (!children.length) {
    const cursor = leafAt(cursors, field.firstLeaf);
    if (cursor.definition !== field.definition) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet leaf definition level',
      );
    }
    return cursor.take();
  }
  if (
    (element.converted_type === 'LIST' ||
      element.logical_type?.type === 'LIST') &&
    children.length === 1
  ) {
    const [item] = children;
    const member = parquetListElement(field);
    if (!item || !member) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet list element');
    }
    return readRepeated(item, cursors, member === item ? undefined : member);
  }
  const result: Row = { __proto__: null };
  for (const child of children) {
    result[child.element.name] = read(child, cursors);
  }
  return result;
}

function readRepeated(
  field: ParquetNestedField,
  cursors: readonly LeafCursor[],
  member?: ParquetNestedField,
): unknown[] {
  const items: unknown[] = [];
  if (present(field, cursors)) {
    do {
      items.push(member ? read(member, cursors) : value(field, cursors));
    } while (continuesRepeatedField(field, cursors));
  } else if (continuesRepeatedField(field, cursors)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected Parquet values after an empty collection',
    );
  }
  return items;
}

function read(
  field: ParquetNestedField,
  cursors: readonly LeafCursor[],
): unknown {
  const kind = field.element.repetition_type;
  if (kind === 'REPEATED') {
    return readRepeated(field, cursors);
  }
  return kind === 'OPTIONAL' && !present(field, cursors)
    ? null
    : value(field, cursors);
}

function primitiveListReader(field: ParquetNestedField) {
  const { element, definition, children, repetition } = field;
  if (
    repetition !== 0 ||
    (element.logical_type?.type !== 'LIST' &&
      element.converted_type !== 'LIST')
  ) {
    return;
  }
  const leaf = parquetListElement(field);
  if (
    !leaf ||
    leaf === children[0] ||
    leaf.children.length !== 0 ||
    leaf.repetition !== 1 ||
    !leaf.element.type
  ) {
    return;
  }
  const elementLevel = leaf.definition;
  const nullable = element.repetition_type === 'OPTIONAL';
  const nullableItem = leaf.element.repetition_type === 'OPTIONAL';
  function readRow(cursor: LeafCursor): unknown[] | null {
    const first = cursor.definition;
    if (first < definition) {
      if (!nullable || first !== definition - 1) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Inconsistent Parquet definition levels',
        );
      }
      cursor.take();
      return null;
    }
    if (first === definition) {
      cursor.take();
      if (cursor.repetition > 0) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Unexpected Parquet values after an empty collection',
        );
      }
      return [];
    }
    const length = cursor.shortListLength();
    const values: unknown[] = length ? new Array(length) : [];
    let index = 0;
    let level = first;
    for (;;) {
      if (level === elementLevel) {
        values[index++] = cursor.take();
      } else if (nullableItem && level === elementLevel - 1) {
        cursor.take();
        values[index++] = null;
      } else {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet leaf definition level',
        );
      }
      const next = cursor.repetition;
      if (next <= 0) {
        return values;
      }
      if (next !== 1) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet repeated item boundary',
        );
      }
      level = cursor.definition;
    }
  }
  const elementId = leaf.element.field_id;
  const decodedIntList = leaf.element.type === 'INT32' &&
    !leaf.element.logical_type && !leaf.element.converted_type &&
    elementId !== undefined ? {
      elementId, elementRequired: !nullableItem, required: !nullable,
    } : undefined;
  return {
    readRow,
    decodedIntList,
    readSegment: (segment: ParquetLevelSegment) => indexParquetLists(
      segment, definition, elementLevel, nullable, nullableItem,
    ),
  };
}

export function assembleParquetNestedField(
  field: ParquetNestedField,
  leaves: readonly ParquetNestedField[],
  input: readonly ParquetLevelSegment[][],
  ranges: PageRanges,
  onChunk: (chunk: ColumnData) => void,
): void {
  const whole = ranges.length === 1 ? ranges[0] : undefined;
  if (whole && leaves.length === 2) {
    const [rowStart, rowEnd] = whole;
    const columnData = materializeParquetMaps(field, input, rowStart, rowEnd);
    if (columnData) {
      onChunk({ columnName: field.element.name, rowStart, rowEnd, columnData });
      return;
    }
  }
  const cursors = leaves.map((leaf, index) => {
    const segments = input[index];
    if (!segments) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet nested column');
    }
    return new LeafCursor(segments, leaf.definition);
  });
  const readList =
    cursors.length === 1 ? primitiveListReader(field) : undefined;
  const single = cursors[0];
  const listSegments = readList ? input[0] : undefined;
  const segment = listSegments?.[0];
  const range = ranges[0];
  if (readList && listSegments?.length === 1 && segment &&
    ranges.length === 1 && segment.rowStart === range?.[0] &&
    segment.rowEnd === range[1]) {
    const read = readList.readSegment(segment);
    let values: unknown[] | undefined;
    onChunk({
      columnName: field.element.name,
      rowStart: segment.rowStart,
      rowEnd: segment.rowEnd,
      get columnData() {
        return (values ??= Array.from(
          { length: segment.rowEnd - segment.rowStart }, (_, row) => read(row),
        ));
      },
      ...(readList.decodedIntList && {
        decodedIntList: { ...readList.decodedIntList, read },
      }),
    });
    return;
  }
  for (const [rowStart, rowEnd] of ranges) {
    const columnData = new Array<unknown>(rowEnd - rowStart);
    if (readList && single) {
      for (let row = rowStart; row < rowEnd; row++) {
        single.seek(row);
        columnData[row - rowStart] = readList.readRow(single);
        single.finishRow();
      }
      onChunk({ columnName: field.element.name, rowStart, rowEnd, columnData });
      continue;
    }
    for (let row = rowStart; row < rowEnd; row++) {
      for (const cursor of cursors) {
        cursor.seek(row);
      }
      columnData[row - rowStart] = read(field, cursors);
      for (const cursor of cursors) {
        cursor.finishRow();
      }
    }
    onChunk({ columnName: field.element.name, rowStart, rowEnd, columnData });
  }
}
