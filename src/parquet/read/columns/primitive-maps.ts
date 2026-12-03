import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { isArray, object } from '../../../metadata/schema/values.js';
import { equalKey } from '../../../values/equality-key.js';
import { mapValue, type MapEntry } from '../../../values/map.js';
import type { ParquetValueReader } from './page-values.js';
import type {
  ParquetLevelSegment, ParquetNestedField,
} from '../values/nested.js';
import type { ParquetLevelPage } from '../pages/index.js';

class ParquetMapEntries {
  constructor(readonly pairs: unknown[]) {}
}

function invalidMapLevels(): never {
  throw new IcebergError('CORRUPT_DATA', 'Inconsistent Parquet map levels');
}

function mapLeafLevels(field: ParquetNestedField) {
  const { element, children, definition } = field;
  const [entry] = children;
  if (
    (element.logical_type?.type !== 'MAP' &&
      element.converted_type !== 'MAP') ||
    field.repetition !== 0 || children.length !== 1 ||
    entry?.element.repetition_type !== 'REPEATED' ||
    entry.children.length !== 2
  ) {
    return;
  }
  const [key, value] = entry.children;
  if (
    key?.element.name !== 'key' || key.children.length ||
    key.element.repetition_type !== 'REQUIRED' || !key.element.type ||
    value?.element.name !== 'value' || value.children.length ||
    !value.element.type || value.element.repetition_type === 'REPEATED'
  ) {
    return;
  }
  return {
    definition,
    minimum: definition - Number(element.repetition_type === 'OPTIONAL'),
    keyLevel: key.definition,
    valueLevel: value.definition,
    valueOptional: value.element.repetition_type === 'OPTIONAL',
  };
}

type MapLevels = NonNullable<ReturnType<typeof mapLeafLevels>>;

function wholeSegment(
  segments: ParquetLevelSegment[] | undefined, start: number, end: number,
): ParquetLevelSegment | undefined {
  const segment = segments?.[0];
  if (segments?.length === 1 && segment &&
    segment.rowStart === start && segment.rowEnd === end) {
    return segment;
  }
}

interface MapRows {
  output: unknown[];
  row: number;
  pairs: unknown[] | undefined;
}

function startMapRow(
  state: MapRows,
  keyDefinition: number | undefined,
  valueDefinition: number | undefined,
  { minimum, keyLevel, definition }: MapLevels,
): void {
  if (
    state.row >= state.output.length || keyDefinition === undefined ||
    keyDefinition < minimum
  ) {
    invalidMapLevels();
  }
  if (keyDefinition < keyLevel) {
    if (valueDefinition !== keyDefinition) {
      invalidMapLevels();
    }
    state.pairs = undefined;
    state.output[state.row++] = keyDefinition < definition
      ? null : new ParquetMapEntries([]);
  } else {
    state.pairs = [];
    state.output[state.row++] = new ParquetMapEntries(state.pairs);
  }
}

function appendMapPage(
  state: MapRows, levels: MapLevels,
  keyPage: ParquetLevelPage, valuePage: ParquetLevelPage,
): void {
  const { repetitions, definitions, count } = keyPage;
  if (
    !repetitions || !definitions || !valuePage.repetitions ||
    !valuePage.definitions
  ) {
    invalidMapLevels();
  }
  const { keyLevel, valueLevel, valueOptional } = levels;
  const minValue = valueLevel - Number(valueOptional);
  let keyIndex = 0;
  let valueIndex = 0;
  for (let index = 0; index < count; index++) {
    const repetition = repetitions[index];
    if (repetition !== valuePage.repetitions[index]) {
      invalidMapLevels();
    }
    const keyDefinition = definitions[index];
    const valueDefinition = valuePage.definitions[index];
    if (repetition === 0) {
      startMapRow(state, keyDefinition, valueDefinition, levels);
      if (!state.pairs) {
        continue;
      }
    }
    if (
      (repetition !== 0 && repetition !== 1) || !state.pairs ||
      keyDefinition !== keyLevel ||
      (valueDefinition !== valueLevel && valueDefinition !== minValue)
    ) {
      invalidMapLevels();
    }
    const key = keyPage.values[keyIndex++];
    if (key == null) {
      invalidMapLevels();
    }
    state.pairs.push(
      key,
      valueDefinition === valueLevel ? valuePage.values[valueIndex++] : null,
    );
  }
}

export function materializeParquetMaps(
  field: ParquetNestedField,
  input: readonly ParquetLevelSegment[][],
  start: number,
  end: number,
): unknown[] | undefined {
  const levels = mapLeafLevels(field);
  const key = wholeSegment(input[0], start, end);
  const value = wholeSegment(input[1], start, end);
  if (!levels || !key || !value || key.pages.length !== value.pages.length ||
    key.pages.some((page, index) => page.count !== value.pages[index]?.count)) {
    return;
  }
  const state: MapRows = {
    output: new Array<unknown>(end - start), row: 0, pairs: undefined,
  };
  for (const [index, page] of key.pages.entries()) {
    appendMapPage(state, levels, page, requiredValue(
      value.pages[index],
      "materializeParquetMaps pages element",
    ));
  }
  if (state.row !== state.output.length) {
    invalidMapLevels();
  }
  return state.output;
}

interface MapProjection {
  entry: string;
  key: string;
  value: string | undefined;
  readKey: ParquetValueReader;
  readValue: ParquetValueReader;
  valueRequired: boolean;
  direct: boolean;
}

function parquetMapValue(entries: MapEntry[]) {
  if (entries.some(([key]) => typeof key === 'object' || Object.is(key, -0))) {
    const byKey = new Map<string, MapEntry>();
    for (const entry of entries) {
      byKey.set(equalKey([entry[0]]), entry);
    }
    return mapValue([...byKey.values()]);
  }
  return new Map(entries);
}

export function projectParquetMap({ entry, key, value, readKey, readValue,
  valueRequired, direct }: MapProjection): ParquetValueReader {
  return (input) => {
    if (input instanceof ParquetMapEntries) {
      const { pairs } = input;
      if (direct) {
        const map = new Map<unknown, unknown>();
        for (let index = 0; index < pairs.length; index += 2) {
          map.set(pairs[index], pairs[index + 1]);
        }
        return map;
      }
      const entries: MapEntry[] = [];
      for (let index = 0; index < pairs.length; index += 2) {
        const rawValue = pairs[index + 1];
        if (rawValue == null && valueRequired) {
          throw new IcebergError('CORRUPT_DATA', 'Null required map entry');
        }
        entries.push([readKey(pairs[index]), readValue(rawValue)]);
      }
      return parquetMapValue(entries);
    }
    const entries = object(input, 'Parquet map')[entry];
    if (!isArray(entries)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet map entries');
    }
    return parquetMapValue(entries.map((raw) => {
      const pair = object(raw, 'Parquet map entry');
      const rawKey = pair[key];
      const rawValue = value === undefined ? null : pair[value];
      if (rawKey == null || (rawValue == null && valueRequired)) {
        throw new IcebergError('CORRUPT_DATA', 'Null required map entry');
      }
      return [readKey(rawKey), readValue(rawValue)];
    }));
  };
}
