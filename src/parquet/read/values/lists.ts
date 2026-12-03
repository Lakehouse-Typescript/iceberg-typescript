import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import {
  copyUtf8Spans, packUtf8, unpackUtf8,
} from '../../../rows/packed-utf8.js';
import type { PackedUtf8, Utf8Span } from '../../../rows/packed-utf8.js';
import type {
  ParquetLevelSegment,
  ParquetNestedField,
} from './nested.js';
import {
  parquetDecodedValueReader,
  parquetUtf8Value,
} from './index.js';
import { parquetListElement } from '../../schema.js';
import type { ColumnData } from '../../types.js';
import type { PackedUtf8List } from '../../../rows/batches.js';
import { validBitmap } from '../../../rows/validity-bitmap.js';
import { bytesPerMebibyte } from '../../../units/bytes.js';

export function packedUtf8ListElement(
  field: ParquetNestedField,
): ParquetNestedField | undefined {
  if (
    field.element.logical_type?.type !== 'LIST' &&
    field.element.converted_type !== 'LIST'
  ) {
    return;
  }
  const [list] = field.children;
  const leaf = parquetListElement(field);
  if (
    leaf === list ||
    leaf?.children.length !== 0 ||
    leaf.repetition !== 1 ||
    leaf.element.type !== 'BYTE_ARRAY' ||
    (leaf.element.repetition_type !== 'REQUIRED' &&
      leaf.element.repetition_type !== 'OPTIONAL') ||
    parquetDecodedValueReader(leaf.element) !== parquetUtf8Value
  ) {
    return;
  }
  return leaf;
}

function addNullListElements(
  values: PackedUtf8,
  levels: Uint8Array | Uint32Array,
  elementLevel: number,
  length: number,
): PackedUtf8 {
  if (values.length === length) {
    return values;
  }
  const valueOffsets = new Int32Array(length + 1);
  const nullBitmap = new Uint8Array(Math.ceil(length / 8));
  let source = 0;
  let index = 0;
  for (const level of levels) {
    if (level < elementLevel) {
      continue;
    }
    if (level > elementLevel) {
      nullBitmap[index >>> 3] =
        requiredValue(
          nullBitmap[index >>> 3],
          "addNullListElements null-bitmap byte",
        ) | (1 << (index & 7));
      source++;
    }
    valueOffsets[++index] = requiredValue(
      values.valueOffsets[source],
      "addNullListElements valueOffsets boundary",
    );
  }
  return {
    ...values,
    length,
    valueOffsets,
    nullBitmap,
    nullCount: length - values.length,
  };
}

interface ListLevels {
  row: number;
  elements: number;
  mayRepeat: boolean;
  nullCount: number;
  nullBitmap?: Uint8Array;
}

function readListLevels(
  state: ListLevels,
  definitions: Uint8Array | Uint32Array,
  repetitions: Uint8Array | Uint32Array,
  count: number,
  valueOffsets: Int32Array,
  length: number,
  listDefinition: number,
  leafDefinition: number,
  elementLevel: number,
): number {
  let physical = 0;
  for (let index = 0; index < count; index++) {
    const definition = definitions[index];
    if (definition === undefined) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Missing Parquet list definition',
      );
    }
    if (repetitions[index] === 0) {
      if (state.row >= length || definition < listDefinition - 1) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet list definition level',
        );
      }
      valueOffsets[state.row] = state.elements;
      if (definition < listDefinition) {
        const bitmap = (state.nullBitmap ??= validBitmap(length));
        const byte = state.row >>> 3;
        bitmap[byte] = requiredValue(
          bitmap[byte],
          "readListLevels bitmap byte",
        ) & ~(1 << (state.row & 7));
        state.nullCount++;
      }
      state.row++;
      state.mayRepeat = definition >= elementLevel;
    } else if (!state.mayRepeat || definition < elementLevel) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet list continuation',
      );
    }
    if (definition >= elementLevel) {
      state.elements++;
    }
    if (definition === leafDefinition) {
      physical++;
    }
  }
  return physical;
}

export function packParquetUtf8List(
  field: ParquetNestedField,
  leaf: ParquetNestedField,
  { rowStart, rowEnd, pages }: ParquetLevelSegment,
): ColumnData | undefined {
  const length = rowEnd - rowStart;
  const budget = 16 * bytesPerMebibyte;
  if (length > budget / 4) {
    return;
  }
  const valueOffsets = new Int32Array(length + 1);
  const spans: Utf8Span[] = [];
  let remaining = budget - valueOffsets.byteLength;
  const state: ListLevels = {
    row: 0,
    elements: 0,
    mayRepeat: false,
    nullCount: 0,
  };
  const elementLevel =
    leaf.definition - Number(leaf.element.repetition_type === 'OPTIONAL');
  for (const page of pages) {
    const { definitions, repetitions, count } = page;
    if (!definitions || !repetitions) {
      throw new IcebergError('CORRUPT_DATA', 'Missing Parquet list levels');
    }
    const first = state.elements;
    const physical = readListLevels(
      state, definitions, repetitions, count, valueOffsets, length,
      field.definition, leaf.definition, elementLevel,
    );
    const values =
      page.packedUtf8 ??
      (Array.isArray(page.values) &&
        packUtf8(page.values, leaf.element.name, remaining));
    if (!values) {
      return;
    }
    if (values.length !== physical || values.nullCount) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet list elements');
    }
    const logical = state.elements - first;
    remaining -=
      values.data.byteLength +
      (logical + 1) * 4 +
      (logical === physical ? 0 : Math.ceil(logical / 8));
    if (remaining < 0) {
      return;
    }
    if (logical) {
      spans.push({
        packed: addNullListElements(values, definitions, elementLevel, logical),
        start: 0,
        end: logical,
      });
    }
  }
  const { row, elements, nullCount, nullBitmap } = state;
  if (row !== length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected Parquet list row coverage',
    );
  }
  valueOffsets[length] = elements;
  const values = spans.length === 1 ? spans[0]?.packed : undefined;
  const packedUtf8List: PackedUtf8List = {
    elementId: leaf.element.field_id,
    length,
    valueOffsets,
    nullCount,
    ...(nullBitmap && { nullBitmap }),
    elements: values ?? copyUtf8Spans(spans, elements),
  };
  return {
    columnName: field.element.name,
    rowStart,
    rowEnd,
    packedUtf8List,
    get columnData() {
      const children = unpackUtf8(packedUtf8List.elements);
      const output = new Array<unknown>(length);
      for (let row = 0; row < length; row++) {
        const present =
          !nullBitmap ||
          ((requiredValue(
            nullBitmap[row >>> 3],
            "columnData null-bitmap byte",
          ) & (1 << (row & 7))) !== 0);
        output[row] = present
          ? children.slice(valueOffsets[row], valueOffsets[row + 1])
          : null;
      }
      return output;
    },
  };
}
