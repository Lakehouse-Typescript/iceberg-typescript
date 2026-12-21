import { requiredValue } from '../../../required-value.js';
import { IcebergError } from '../../../errors.js';
import { object } from '../../../metadata/schema/values.js';
import type {
  DecodedArray,
  SchemaElement,
  SchemaTree,
} from '../../types.js';

export type WriteLevels = number[] | Uint8Array;

export interface PageData {
  values: DecodedArray;
  definitionLevels: WriteLevels;
  repetitionLevels: WriteLevels;
  maxDefinitionLevel: number;
  maxRepetitionLevel: number;
}

function container(
  element: SchemaElement | undefined,
): 'LIST' | 'MAP' | undefined {
  const kind = element?.logical_type?.type ?? element?.converted_type;
  if (kind === 'FINITE_VECTOR') {
    return 'LIST';
  }
  return kind === 'LIST' || kind === 'MAP' ? kind : undefined;
}

function flatDefinitionLevels(rows: DecodedArray): WriteLevels {
  let firstNull = 0;
  while (firstNull < rows.length && rows[firstNull] != null) {
    firstNull++;
  }
  if (firstNull === rows.length) {
    return [];
  }
  const levels = new Uint8Array(rows.length);
  levels.fill(1, 0, firstNull);
  for (let row = firstNull + 1; row < rows.length; row++) {
    levels[row] = Number(rows[row] != null);
  }
  return levels;
}

function flatColumnValues(
  rootColumn: SchemaElement,
  rows: DecodedArray,
): PageData {
  const optional = rootColumn.repetition_type === 'OPTIONAL';
  return {
    values: rows,
    definitionLevels: optional ? flatDefinitionLevels(rows) : [],
    repetitionLevels: [],
    maxDefinitionLevel: optional ? 1 : 0,
    maxRepetitionLevel: 0,
  };
}

function primitiveStructValues(
  rows: DecodedArray,
  parent: SchemaElement,
  leaf: SchemaElement,
): PageData {
  const parentLevel = Number(parent.repetition_type === 'OPTIONAL');
  const leafOptional = leaf.repetition_type === 'OPTIONAL';
  const maxDefinitionLevel = parentLevel + Number(leafOptional);
  const values = new Array<unknown>(rows.length);
  const definitionLevels = new Uint8Array(
    maxDefinitionLevel ? rows.length : 0,
  );
  for (let row = 0; row < rows.length; row++) {
    const record = rows[row];
    if (record == null && parentLevel) {
      values[row] = null;
      continue;
    }
    if (record == null) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Missing required Parquet field ${parent.name}`,
      );
    }
    const value = object(record, 'Parquet struct')[leaf.name];
    if (value == null && !leafOptional) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Missing required Parquet field ${leaf.name}`,
      );
    }
    values[row] = value ?? null;
    if (maxDefinitionLevel) {
      definitionLevels[row] = value == null ? parentLevel : maxDefinitionLevel;
    }
  }
  return {
    values, definitionLevels, repetitionLevels: [],
    maxDefinitionLevel, maxRepetitionLevel: 0,
  };
}

function primitiveCollectionValues(
  rows: DecodedArray,
  collection: SchemaElement,
  item: SchemaElement,
  mapEntry: boolean,
): PageData {
  const collectionLevel = Number(collection.repetition_type === 'OPTIONAL');
  const itemLevel = collectionLevel + 1;
  const maxDefinitionLevel =
    itemLevel + Number(item.repetition_type === 'OPTIONAL');
  let count = 0;
  for (let row = 0; row < rows.length; row++) {
    const items: unknown = rows[row];
    count += Array.isArray(items) ? Math.max(1, items.length) : 1;
  }
  const values = new Array<unknown>(count);
  const definitionLevels = new Uint8Array(count);
  const repetitionLevels = new Uint8Array(count);
  let entry = 0;
  for (let row = 0; row < rows.length; row++) {
    const items: unknown = rows[row];
    if (items == null && collectionLevel) {
      values[entry++] = null;
    } else if (Array.isArray(items)) {
      if (!items.length) {
        values[entry] = null;
        definitionLevels[entry++] = collectionLevel;
      }
      for (let index = 0; index < items.length; index++) {
        const raw: unknown = items[index];
        const value = mapEntry
          ? object(raw, 'Parquet map entry')[item.name]
          : raw;
        if (value == null && itemLevel === maxDefinitionLevel) {
          throw new IcebergError(
            'INVALID_ARGUMENT', `Missing required Parquet field ${item.name}`,
          );
        }
        values[entry] = value ?? null;
        definitionLevels[entry] =
          value == null ? itemLevel : maxDefinitionLevel;
        repetitionLevels[entry++] = Number(index > 0);
      }
    } else {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        items == null
          ? `Missing required Parquet field ${collection.name}`
          : `Expected a Parquet collection for ${collection.name}`,
      );
    }
  }
  return {
    values, definitionLevels, repetitionLevels,
    maxDefinitionLevel, maxRepetitionLevel: 1,
  };
}

export function encodeNestedValues(
  path: readonly SchemaTree[],
  rows: DecodedArray,
): PageData {
  const rootColumn = requiredValue(
    path[1],
    "encodeNestedValues path element",
  ).element;
  if (path.length === 2) {
    return flatColumnValues(rootColumn, rows);
  }
  const child = path[2]?.element;
  if (
    path.length === 3 && !container(rootColumn) && child?.type &&
    rootColumn.repetition_type !== 'REPEATED' &&
    child.repetition_type !== 'REPEATED'
  ) {
    return primitiveStructValues(rows, rootColumn, child);
  }
  const item = path[3]?.element;
  const kind = container(rootColumn);
  if (
    path.length === 4 &&
    (kind === 'MAP' || kind === 'LIST') &&
    child?.repetition_type === 'REPEATED' && item?.type &&
    item.repetition_type !== 'REPEATED'
  ) {
    return primitiveCollectionValues(rows, rootColumn, item, kind === 'MAP');
  }
  return encodeNestedColumnValues(path, rows);
}

function encodeNestedColumnValues(
  path: readonly SchemaTree[],
  rows: DecodedArray,
): PageData {
  let maxDefinitionLevel = 0;
  let maxRepetitionLevel = 0;
  const steps = path.slice(1).map(({ element }, depth) => {
    const optional = element.repetition_type === 'OPTIONAL';
    const repeated = element.repetition_type === 'REPEATED';
    if (optional || repeated) {
      maxDefinitionLevel++;
    }
    if (repeated) {
      maxRepetitionLevel++;
    }
    return {
      name: element.name,
      optional,
      repeated,
      level: maxRepetitionLevel,
      collection: container(element),
      mapEntry: repeated && container(path[depth]?.element) === 'MAP',
    };
  });
  const values: unknown[] = [];
  const definitionLevels: number[] = [];
  const repetitionLevels: number[] = [];

  function emit(value: unknown, definition: number, repetition: number): void {
    values.push(value);
    if (maxDefinitionLevel) {
      definitionLevels.push(definition);
    }
    if (maxRepetitionLevel) {
      repetitionLevels.push(repetition);
    }
  }

  function visit(
    depth: number,
    value: unknown,
    definition: number,
    repetition: number,
  ): void {
    const step = requiredValue(steps[depth], "visit steps element");
    if (value == null) {
      if (!step.optional) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Missing required Parquet field ${step.name}`,
        );
      }
      emit(null, definition, repetition);
      return;
    }
    if (step.optional) {
      definition++;
    }
    const child = steps[depth + 1];
    if (!child) {
      emit(value, definition, repetition);
    } else if (step.repeated) {
      if (!Array.isArray(value)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Expected a Parquet collection for ${step.name}`,
        );
      }
      if (!value.length) {
        emit(null, definition, repetition);
      }
      for (let index = 0; index < value.length; index++) {
        const item: unknown = value[index];
        const member = step.mapEntry
          ? object(item, 'Parquet map entry')[child.name]
          : item;
        visit(
          depth + 1,
          member,
          definition + 1,
          index === 0 ? repetition : step.level,
        );
      }
    } else {
      const member = step.collection
        ? value
        : object(value, 'Parquet struct')[child.name];
      visit(depth + 1, member, definition, repetition);
    }
  }

  for (let row = 0; row < rows.length; row++) {
    visit(0, rows[row], 0, 0);
  }
  return {
    values,
    definitionLevels,
    repetitionLevels,
    maxDefinitionLevel,
    maxRepetitionLevel,
  };
}

export interface ParquetColumnData {
  name: string;
  data: DecodedArray;
}
