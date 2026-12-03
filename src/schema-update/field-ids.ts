import { fieldDefaultKeys } from '../metadata/schema/field-values.js';
import type { Field, IcebergType } from '../metadata/index.js';
import { fileChildCount } from '../values/file-value.js';
import { rekeyDefault } from './defaults.js';

function assignTypeId(type: IcebergType, nextId: () => number): number {
  const id = nextId();
  if (type === 'file') {
    for (let index = 0; index < fileChildCount; index++) {
      nextId();
    }
  }
  return id;
}

export function assignTypeIds(
  type: IcebergType, nextId: () => number,
): IcebergType {
  if (typeof type === 'string') {
    return type;
  }
  switch (type.type) {
    case 'struct': {
      const fields = type.fields.map((field) => ({
        ...field,
        id: assignTypeId(field.type, nextId),
      }));
      return {
        ...type,
        fields: fields.map((field) => assignFieldIds(field, nextId, field.id)),
      };
    }
    case 'list':
      return {
        ...type,
        'element-id': assignTypeId(type.element, nextId),
        element: assignTypeIds(type.element, nextId),
      };
    case 'map': {
      const keyId = assignTypeId(type.key, nextId);
      const valueId = assignTypeId(type.value, nextId);
      return {
        ...type,
        'key-id': keyId,
        key: assignTypeIds(type.key, nextId),
        'value-id': valueId,
        value: assignTypeIds(type.value, nextId),
      };
    }
  }
}

export function assignFieldIds(
  field: Omit<Field, 'id'>,
  nextId: () => number,
  id = assignTypeId(field.type, nextId),
): Field {
  const type = assignTypeIds(field.type, nextId);
  const result = { ...field, id, type };
  for (const key of fieldDefaultKeys) {
    if (field[key] !== undefined) {
      result[key] = rekeyDefault(field.type, type, field[key]);
    }
  }
  return result;
}
