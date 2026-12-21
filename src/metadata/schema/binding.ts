import { IcebergError } from '../../errors.js';
import { freezeOwnedSnapshot } from '../snapshot/frozen.js';
import type { DeepReadonly, Field, IcebergType, Schema, SchemaInput }
  from '../types.js';
import { sameIcebergType } from './schema.js';

type InputField = DeepReadonly<Field>;
type InputType = DeepReadonly<IcebergType>;

function mismatch(path: string, detail: string): never {
  throw new IcebergError(
    'SCHEMA_MISMATCH', `Schema mismatch at ${path || '<root>'}. ${detail}`,
  );
}

function matchType(
  expected: InputType,
  actual: InputType,
  byId: boolean,
  path: string,
): IcebergType {
  if (typeof expected === 'string' || typeof actual === 'string') {
    if (typeof expected !== 'string' || typeof actual !== 'string' ||
      !sameIcebergType(expected, actual)) {
      mismatch(path, 'The field type changed');
    }
    return actual;
  }
  if (expected.type === 'struct' && actual.type === 'struct') {
    return {
      type: 'struct',
      fields: matchFields(expected.fields, actual.fields, byId, path),
    };
  }
  if (expected.type === 'list' && actual.type === 'list') {
    if ((byId && expected['element-id'] !== actual['element-id']) ||
      expected['element-required'] !== actual['element-required']) {
      mismatch(path, 'The list element changed');
    }
    return {
      type: 'list',
      'element-id': actual['element-id'],
      'element-required': actual['element-required'],
      element: matchType(
        expected.element, actual.element, byId, path + '.element',
      ),
    };
  }
  if (expected.type === 'map' && actual.type === 'map') {
    if ((byId && (expected['key-id'] !== actual['key-id'] ||
      expected['value-id'] !== actual['value-id'])) ||
      expected['value-required'] !== actual['value-required']) {
      mismatch(path, 'The map key or value changed');
    }
    return {
      type: 'map',
      'key-id': actual['key-id'],
      'value-id': actual['value-id'],
      'value-required': actual['value-required'],
      key: matchType(expected.key, actual.key, byId, path + '.key'),
      value: matchType(expected.value, actual.value, byId, path + '.value'),
    };
  }
  return mismatch(path, 'The field type changed');
}

function matchFields(
  expected: readonly InputField[],
  actual: readonly InputField[],
  byId: boolean,
  parent: string,
): Field[] {
  const index = new Map<string | number, InputField>(actual.map((field) => [
    byId ? field.id : field.name, field,
  ]));
  return expected.map((field) => {
    const path = parent ? parent + '.' + field.name : field.name;
    const match = index.get(byId ? field.id : field.name);
    if (!match || match.name !== field.name ||
      match.required !== field.required) {
      mismatch(path, 'The field, its name or its requiredness changed');
    }
    return {
      id: match.id,
      name: match.name,
      required: match.required,
      type: matchType(field.type, match.type, byId, path),
    };
  });
}

/** Resolves fields to table IDs or checks previously resolved IDs. */
export function bindSchemaFields(
  expected: SchemaInput,
  actual: SchemaInput,
  byId: boolean,
): SchemaInput {
  const schema: Schema = {
    type: 'struct',
    'schema-id': actual['schema-id'],
    fields: matchFields(expected.fields, actual.fields, byId, ''),
  };
  return freezeOwnedSnapshot(schema);
}

export function assertSchemaFields(
  expected: SchemaInput, actual: SchemaInput,
): void {
  matchFields(expected.fields, actual.fields, true, '');
}
