import type { Row } from '../rows/index.js';
import { IcebergError } from '../errors.js';
import { fieldPath, nestedValue } from '../metadata/fields.js';
import type { Field } from '../metadata/index.js';
import type { BoundPredicate, IntegerMembership } from '../predicate/index.js';
import type {
  ColumnReadStages, IntegerSelection, StringSelection,
} from '../rows/batches.js';
import type { EqualityDelete } from './deletes.js';
import { publicValue } from './projection.js';

export interface ColumnSelection {
  names: readonly string[];
  integers?: IntegerSelection;
  strings?: StringSelection;
  directDelete?: { index: number; members: IntegerMembership['members'] };
  stages?: ColumnReadStages;
  appendProjection(
    input: readonly unknown[],
    targets: readonly unknown[][],
  ): void;
  append(input: readonly unknown[], targets: readonly unknown[][]): boolean;
}

type InputColumn = { field: Field; index: number };
type OutputColumn = InputColumn & { reshape: boolean };

function filterFieldIds(
  fields: readonly Field[],
  filters: readonly (BoundPredicate | undefined)[],
): Set<number> {
  const ids = new Set<number>();
  for (const filter of filters) {
    for (const id of filter?.fieldIds ?? []) {
      const head = fieldPath(fields, id)?.[0];
      if (!head) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing scan column for filter field ID ${id}`,
        );
      }
      ids.add(head.id);
    }
  }
  return ids;
}

function integerDeleteMembership(
  singleDelete: EqualityDelete | undefined,
): IntegerMembership | undefined {
  const path =
    singleDelete?.paths.length === 1 ? singleDelete.paths[0] : undefined;
  const field = path?.length === 1 ? path[0] : undefined;
  if (singleDelete && field?.type === 'int' && field.required) {
    const { has } = singleDelete.keys.bind<number | bigint>([(value) => value]);
    return { id: field.id, members: { has }, negated: true };
  }
}

function columnSelectionFastPaths(
  columns: ReadonlyMap<number, InputColumn>,
  outputColumns: readonly OutputColumn[],
  predicate: BoundPredicate | undefined,
  deleteMembership: IntegerMembership | undefined,
) {
  const integerFilter =
    predicate?.integerRange ?? predicate?.integerMembership ?? deleteMembership;
  const integerIndex = integerFilter && columns.get(integerFilter.id)?.index;
  const integers =
    integerFilter &&
    integerIndex !== undefined &&
    outputColumns.every((column) => !column.reshape)
      ? {
          ...integerFilter,
          index: integerIndex,
          outputs: outputColumns.map((column) => column.index),
        }
      : undefined;
  const stringFilter = predicate?.stringMembership;
  const stringIndex = stringFilter && columns.get(stringFilter.id)?.index;
  const strings =
    stringFilter &&
    stringIndex !== undefined &&
    outputColumns.every((column) => !column.reshape)
      ? {
          ...stringFilter,
          index: stringIndex,
          outputs: outputColumns.map((column) => column.index),
        }
      : undefined;
  return { integerIndex, integers, strings };
}

function columnReader(index: number, path: readonly Field[]) {
  if (path.length === 1) {
    return (input: readonly unknown[]) => input[index] ?? null;
  }
  const children = path.slice(1);
  return (input: readonly unknown[]) => nestedValue(input[index], children);
}

function bindDeleteMatches(
  deletes: readonly EqualityDelete[],
  columnFor: (id: number) => InputColumn,
) {
  return deletes.map(
    ({ paths, keys }) =>
      keys.bind<readonly unknown[]>(
        paths.map((path) => {
          const head = path[0];
          if (!head) {
            throw new IcebergError(
              'INVALID_METADATA',
              'Empty equality delete field path',
            );
          }
          return columnReader(columnFor(head.id).index, path);
        }),
      ).has,
  );
}

function rangeStage(
  fields: readonly Field[],
  filters: readonly (BoundPredicate | undefined)[],
): ColumnReadStages['range'] {
  function conjuncts(filter: BoundPredicate): readonly BoundPredicate[] {
    return filter.conjuncts?.flatMap(conjuncts) ?? [filter];
  }
  const terms = filters.flatMap((filter) => filter ? conjuncts(filter) : []);
  if (terms.length < 2 || terms.some((term) =>
    !term.plainComparison && !term.integerRange)) {
    return;
  }
  let best: NonNullable<ColumnReadStages['range']> | undefined;
  for (const { integerRange } of terms) {
    if (!integerRange) {
      continue;
    }
    const { id, lower, upper } = integerRange;
    const index = fields.findIndex((field) => field.id === id);
    if (index >= 0 && (!best || upper - lower < best.upper - best.lower)) {
      best = { index, lower, upper };
    }
  }
  return best;
}

function scanReadStages(
  fields: readonly Field[],
  outputColumns: readonly OutputColumn[],
  filters: readonly (BoundPredicate | undefined)[],
  matches: ColumnReadStages['matches'],
  hasDeletes: boolean,
  hasBoundFilter: boolean,
): ColumnReadStages | undefined {
  if (hasDeletes || !hasBoundFilter) {
    return;
  }
  const filter = filterFieldIds(fields, filters);
  const projection = outputColumns
    .filter(({ field }) => !filter.has(field.id))
    .map(({ index }) => index);
  const range = rangeStage(fields, filters);
  if (projection.length || range) {
    return {
      ...(range && { range }),
      filter: fields.flatMap(({ id }, index) =>
        filter.has(id) && range?.index !== index ? [index] : []),
      projection,
      matches,
    };
  }
}

export function columnSelection(
  fields: readonly Field[],
  projection: readonly Field[],
  deletes: readonly EqualityDelete[],
  residual?: BoundPredicate,
  predicate?: BoundPredicate,
): ColumnSelection {
  const columns = new Map(
    fields.map((field, index) => [field.id, { field, index }]),
  );
  function columnFor(id: number) {
    const column = columns.get(id);
    if (!column) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        `Missing scan column for field ID ${id}`,
      );
    }
    return column;
  }
  function bindPath(path: readonly Field[]) {
    const head = path[0];
    const column = head && columns.get(head.id);
    if (!column || column.field.name !== head.name) {
      return;
    }
    return columnReader(column.index, path);
  }
  const residualColumns = residual?.bindColumns?.(bindPath);
  const predicateColumns = predicate?.bindColumns?.(bindPath);
  const filterFields = filterFieldIds(fields, [
    residualColumns ? undefined : residual,
    predicateColumns ? undefined : predicate,
  ]);
  const deleteMatches = bindDeleteMatches(deletes, columnFor);
  const filterColumns = [...filterFields].map((id) => {
    const { index, field } = columnFor(id);
    return { index, name: field.name };
  });
  const outputColumns = projection.map((field) => {
    const input = columnFor(field.id);
    return { index: input.index, field, reshape: field !== input.field };
  });
  const singleDelete = deletes.length === 1 ? deletes[0] : undefined;
  const deleteMembership =
    !residual && !predicate ? integerDeleteMembership(singleDelete) : undefined;
  const { integerIndex, integers, strings } = columnSelectionFastPaths(
    columns,
    outputColumns,
    !residual && deletes.length === 0 ? predicate : undefined,
    deleteMembership,
  );
  const directDelete =
    deleteMembership &&
    integerIndex !== undefined &&
    outputColumns.length === fields.length &&
    outputColumns.every(
      (column, index) => !column.reshape && column.index === index,
    )
      ? {
          index: integerIndex,
          members:
            singleDelete?.keys.int32Members?.() ?? deleteMembership.members,
        }
      : undefined;
  const row: Row = { __proto__: null };
  const matches = (input: readonly unknown[]): boolean => {
    for (const deleted of deleteMatches) {
      if (deleted(input)) {
        return false;
      }
    }
    for (const { index, name } of filterColumns) {
      row[name] = input[index];
    }
    return (!residual || (residualColumns
      ? residualColumns(input) : residual.evaluate(row)) === true) &&
      (!predicate || (predicateColumns
        ? predicateColumns(input) : predicate.evaluate(row)) === true);
  };
  function appendProjection(
    input: readonly unknown[],
    targets: readonly unknown[][],
  ): void {
    let targetIndex = 0;
    for (const { index, field, reshape } of outputColumns) {
      const target = targets[targetIndex++];
      if (!target) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing scan result column for ${field.name}`,
        );
      }
      const value = input[index];
      target.push(reshape ? publicValue(field.type, value) : value);
    }
  }
  const stages = scanReadStages(
    fields, outputColumns, [residual, predicate], matches,
    deletes.length > 0,
    [residualColumns, predicateColumns].some(Boolean),
  );
  return {
    names: projection.map((field) => field.name),
    ...(integers && { integers }),
    ...(strings && { strings }),
    ...(directDelete && { directDelete }),
    ...(stages && { stages }),
    appendProjection,
    append(input, targets) {
      if (!matches(input)) {
        return false;
      }
      appendProjection(input, targets);
      return true;
    },
  };
}
