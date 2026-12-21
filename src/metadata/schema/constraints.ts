import { IcebergError, invalidMetadata } from '../../errors.js';
import { isDeepStrictEqual } from 'node:util';
import { geospatialType } from '../../geospatial/index.js';
import { fieldPath } from './fields.js';
import { fileFields } from '../../values/file-value.js';
import {
  INT_MAX,
  array,
  asLong,
  integer,
  object,
  string,
  stringValues,
} from './values.js';
import { indexSchema, schemaFor } from './schema.js';
import { isVectorType } from './vector.js';
import { parseIcebergJson, stringifyIcebergJson } from '../json.js';
import type { Field, LongLike, Schema, TableMetadata } from '../index.js';
import {
  validateStoredPredicate,
} from '../../expressions/stored-expression.js';
import type { StoredPredicate } from '../../expressions/stored-expression.js';

export type ConstraintInput = {
  name: string;
  enforced: boolean;
} & (
  | { type: 'check'; expression: StoredPredicate; 'field-ids'?: never }
  | {
      type: 'unique' | 'primary-key';
      'field-ids': number[];
      expression?: never;
    }
);

export type Constraint = ConstraintInput & {
  'constraint-id': number;
  'timestamp-ms': LongLike;
};

export type ConstraintEdit =
  | { action: 'add'; constraint: ConstraintInput }
  | { action: 'update'; name: string; constraint: ConstraintInput }
  | { action: 'remove'; name: string };

export const constraintStatuses = stringValues(
  'validated', 'valid', 'invalid', 'unvalidated',
);
type ConstraintStatus = (typeof constraintStatuses)[number];
export type ConstraintStatuses = Partial<Record<ConstraintStatus, number[]>>;
const statuses: ReadonlySet<string> = new Set(constraintStatuses);

function id(value: unknown, label: string, minimum = 1): number {
  const result = integer(value, label);
  if (result < minimum || result > INT_MAX) {
    invalidMetadata('Invalid ' + label);
  }
  return result;
}

function constraintFields(
  values: unknown,
  schema: Schema,
  primary: boolean,
): number[] {
  const seen = new Set<number>();
  const result = array(values, 'constraint field IDs').map((value) => {
    const fieldId = id(value, 'constraint field ID');
    const path = fieldPath(schema.fields, fieldId);
    const type: unknown = path?.at(-1)?.type;
    if (
      !path ||
      typeof type !== 'string' ||
      isVectorType(type) ||
      ['float', 'double', 'unknown', 'variant', 'file'].includes(type) ||
      geospatialType(type) ||
      (primary && path.some((field) => !field.required)) ||
      seen.has(fieldId)
    ) {
      invalidMetadata('Invalid field for key constraint ' + fieldId);
    }
    seen.add(fieldId);
    return fieldId;
  });
  if (!result.length) {
    invalidMetadata('A key constraint needs at least one field');
  }
  return result;
}

function constraintIdentity(
  raw: Record<string, unknown>,
  last: number,
  ids: Set<number>,
  names: Set<string>,
): void {
  const constraintId = id(raw['constraint-id'], 'constraint-id');
  const name = string(raw.name, 'constraint name');
  if (constraintId > last || ids.has(constraintId)) {
    invalidMetadata('Invalid or duplicate constraint ID ' + constraintId);
  }
  if (!name || !name.isWellFormed() || names.has(name)) {
    invalidMetadata('Invalid or duplicate constraint name ' + name);
  }
  if (typeof raw.enforced !== 'boolean') {
    invalidMetadata('Invalid constraint enforcement flag');
  }
  raw['timestamp-ms'] = asLong(raw['timestamp-ms'], 'constraint timestamp-ms');
  ids.add(constraintId);
  names.add(name);
}

function checkConstraintFields(
  indexed: ReadonlyMap<number, Field>,
): Set<number> {
  const fields = new Set(indexed.keys());
  for (const field of indexed.values()) {
    if (field.type !== 'file') {
      continue;
    }
    for (const child of fileFields(field.id)) {
      fields.delete(child.id);
    }
  }
  return fields;
}

function snapshotStatuses(value: unknown): void {
  const assigned = new Set<number>();
  for (const [status, ids] of Object.entries(
    object(value, 'constraint statuses'),
  )) {
    if (!statuses.has(status)) {
      invalidMetadata('Unknown constraint status ' + status);
    }
    for (const input of array(ids, 'constraint status IDs')) {
      const idValue = id(input, 'constraint status ID');
      if (assigned.has(idValue)) {
        invalidMetadata('Duplicate snapshot constraint status ID ' + idValue);
      }
      assigned.add(idValue);
    }
  }
}

export function validateTableConstraints(
  table: TableMetadata,
  proposedSchema?: Schema,
  index: (schema: Schema) => ReadonlyMap<number, Field> = indexSchema,
): void {
  if (table['format-version'] < 4) {
    if (
      table.constraints !== undefined ||
      table['last-constraint-id'] !== undefined ||
      table.snapshots?.some(
        (snapshot) => snapshot['constraint-statuses'] !== undefined,
      )
    ) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Constraints require Iceberg format version 4',
      );
    }
    return;
  }
  const lastValue = table['last-constraint-id'];
  const last =
    lastValue === undefined ? 0 : id(lastValue, 'last-constraint-id', 0);
  const ids = new Set<number>();
  const names = new Set<string>();
  let primary = false;
  let schema = proposedSchema;
  let fields: Set<number> | undefined;
  for (const candidate of table.constraints === undefined
    ? []
    : array(table.constraints, 'table constraints')) {
    const raw = object(candidate, 'constraint');
    constraintIdentity(raw, last, ids, names);
    schema ??= schemaFor(table);
    if (raw.type === 'check') {
      if (Object.hasOwn(raw, 'field-ids')) {
        invalidMetadata('Check constraints cannot declare field-ids');
      }
      const current = (fields ??= checkConstraintFields(index(schema)));
      validateStoredPredicate(raw.expression, (id) => {
        if (!current.has(id)) {
          invalidMetadata('Unknown check constraint field ID ' + id);
        }
      });
    } else if (raw.type === 'unique' || raw.type === 'primary-key') {
      if (Object.hasOwn(raw, 'expression')) {
        invalidMetadata('Key constraints cannot declare an expression');
      }
      if (raw.type === 'primary-key' && primary) {
        invalidMetadata('A table can have only one primary key');
      }
      primary ||= raw.type === 'primary-key';
      constraintFields(raw['field-ids'], schema, raw.type === 'primary-key');
    } else {
      invalidMetadata('Unknown constraint type ' + String(raw.type));
    }
  }
  for (const snapshot of table.snapshots ?? []) {
    const value = snapshot['constraint-statuses'];
    if (value !== undefined) {
      snapshotStatuses(value);
    }
  }
}

export function assertWritableConstraints(table: TableMetadata): void {
  if (table.constraints?.some((constraint) => constraint.enforced)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Writing tables with enforced constraints is unavailable',
    );
  }
}

export function identifierFields(
  table: TableMetadata,
  schema: Schema,
): readonly number[] | undefined {
  if (table['format-version'] === 4) {
    return table.constraints?.find(
      (constraint) => constraint.type === 'primary-key',
    )?.['field-ids'];
  }
  return schema['identifier-field-ids'];
}

export function unvalidatedConstraints(
  table: TableMetadata,
): ConstraintStatuses | undefined {
  const unvalidated = table.constraints?.map(
    (constraint) => constraint['constraint-id'],
  );
  if (unvalidated?.length) {
    return { unvalidated };
  }
}

function sameRule(existing: Constraint, next: ConstraintInput): boolean {
  if (existing.type === 'check' && next.type === 'check') {
    return isDeepStrictEqual(
      existing.expression,
      parseIcebergJson(stringifyIcebergJson(next.expression)),
    );
  }
  if (
    existing.type === 'check' ||
    next.type === 'check' ||
    existing.type !== next.type
  ) {
    return false;
  }
  const [before, after] = [existing['field-ids'], next['field-ids']];
  return (
    before.length === after.length && before.every((id) => after.includes(id))
  );
}

export function planConstraintEdits(
  table: TableMetadata,
  edits: readonly ConstraintEdit[],
  timestampMs: LongLike,
): TableMetadata | undefined {
  if (table['format-version'] !== 4) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Constraints require Iceberg format version 4',
    );
  }
  const changes = new Map(
    table.constraints?.map((constraint) => [
      constraint.name,
      structuredClone(constraint),
    ]),
  );
  let last = table['last-constraint-id'] ?? 0;
  let changed = false;
  for (const edit of edits) {
    if (
      edit.action !== 'add' &&
      edit.action !== 'remove' &&
      edit.action !== 'update'
    ) {
      throw new IcebergError('INVALID_ARGUMENT', 'Unknown constraint edit');
    }
    const prior = edit.action === 'add' ? undefined : changes.get(edit.name);
    if (edit.action !== 'add' && !prior) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown constraint ${edit.name}`,
      );
    }
    if (edit.action === 'remove') {
      changes.delete(edit.name);
      changed = true;
      continue;
    }
    const next = structuredClone(edit.constraint);
    if (changes.has(next.name) && next.name !== prior?.name) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Duplicate constraint name ${next.name}`,
      );
    }
    const same = prior !== undefined && sameRule(prior, next);
    if (same && prior.name === next.name && prior.enforced === next.enforced) {
      continue;
    }
    const constraintId = same
      ? prior['constraint-id']
      : id(++last, 'next constraint ID');
    if (prior) {
      changes.delete(prior.name);
    }
    changes.set(next.name, {
      ...next,
      'constraint-id': constraintId,
      'timestamp-ms': asLong(timestampMs, 'constraint timestamp-ms'),
    });
    changed = true;
  }
  if (!changed) {
    return;
  }
  const result = {
    ...table,
    'last-constraint-id': last,
    constraints: [...changes.values()],
  };
  validateTableConstraints(result);
  return result;
}

export function upgradeIdentifierConstraints(
  table: TableMetadata,
  timestampMs: LongLike,
): TableMetadata {
  const schema = schemaFor(table);
  const identifiers = schema['identifier-field-ids'];
  const clean = ({
    'identifier-field-ids': _identifierFieldIds,
    ...value
  }: Schema): Schema => value;
  let result = table.schemas?.some(
    (value) => value['identifier-field-ids'] !== undefined,
  )
    ? { ...table, schemas: table.schemas.map(clean) }
    : table;
  if (result.schema?.['identifier-field-ids'] !== undefined) {
    result = { ...result, schema: clean(result.schema) };
  }
  if (
    !identifiers?.length ||
    result.constraints?.some((constraint) => constraint.type === 'primary-key')
  ) {
    return result;
  }
  let fieldIds: number[];
  try {
    fieldIds = constraintFields(identifiers, schema, true);
  } catch {
    return result;
  }
  const next = id(
    (result['last-constraint-id'] ?? 0) + 1,
    'next constraint ID',
  );
  const names = new Set(
    result.constraints?.map((constraint) => constraint.name),
  );
  let name = 'primary_key';
  while (names.has(name)) {
    name += '_';
  }
  const constraint: Constraint = {
    'constraint-id': next,
    name,
    type: 'primary-key',
    'field-ids': fieldIds,
    enforced: false,
    'timestamp-ms': asLong(timestampMs, 'constraint timestamp-ms'),
  };
  return {
    ...result,
    'last-constraint-id': next,
    constraints: [...(result.constraints ?? []), constraint],
  };
}
