import { IcebergError } from '../../errors.js';
import { parseFunctionType } from '../../function-metadata/parse.js';
import type { FunctionDataType } from '../../function-metadata/index.js';
import type { IcebergType } from '../../metadata/index.js';
import { array, object } from '../../metadata/schema/values.js';
import { mapEntries, mapValue } from '../../values/map.js';
import { primitiveValue } from '../../values/primitive.js';
import { variantForWrite } from '../../variant/decode.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { vectorValue } from '../../values/vector.js';

function resultType(
  declared: FunctionDataType,
  hint: IcebergType | undefined,
  nextId: () => number,
): IcebergType {
  if (typeof declared === 'string') {
    return declared;
  }
  const nested = typeof hint !== 'string' ? hint : undefined;
  switch (declared.type) {
    case 'list': {
      const list = nested?.type === 'list' ? nested : undefined;
      return {
        type: 'list',
        'element-id': list?.['element-id'] ?? nextId(),
        'element-required': list?.['element-required'] ?? false,
        element: resultType(declared.element, list?.element, nextId),
      };
    }
    case 'map': {
      const map = nested?.type === 'map' ? nested : undefined;
      return {
        type: 'map',
        'key-id': map?.['key-id'] ?? nextId(),
        'value-id': map?.['value-id'] ?? nextId(),
        'value-required': map?.['value-required'] ?? false,
        key: resultType(declared.key, map?.key, nextId),
        value: resultType(declared.value, map?.value, nextId),
      };
    }
    case 'struct': {
      const struct = nested?.type === 'struct' ? nested : undefined;
      return {
        type: 'struct',
        fields: declared.fields.map(({ name, type }) => {
          const field = struct?.fields.find((field) => field.name === name);
          return {
            id: field?.id ?? nextId(),
            name,
            required: field?.required ?? false,
            type: resultType(type, field?.type, nextId),
          };
        }),
      };
    }
  }
}

function resultValue(
  type: IcebergType, value: unknown, required = false,
): unknown {
  if (value == null) {
    if (required) {
      throw new IcebergError(
        'INVALID_ARGUMENT', 'Null required function value',
      );
    }
    return null;
  }
  if (typeof type === 'string') {
    if (isVectorType(type)) {
      return vectorValue(type, value);
    }
    return type === 'variant'
      ? variantForWrite(value) : primitiveValue(type, value);
  }
  switch (type.type) {
    case 'struct': {
      const fields = object(value, 'function result struct');
      return Object.fromEntries(type.fields.map(({ name, type, required }) => [
        name,
        resultValue(type, Object.hasOwn(fields, name) ? fields[name] : null,
          required),
      ]));
    }
    case 'list':
      return Array.from(array(value, 'function result list'), (item) =>
        resultValue(type.element, item, type['element-required']),
      );
    case 'map': {
      const entries = mapEntries(value) ??
        Object.entries(object(value, 'function result map'));
      return mapValue(Array.from(entries, ([key, entry]) => [
        resultValue(type.key, key, true),
        resultValue(type.value, entry, type['value-required']),
      ]));
    }
  }
}

export function functionResult(declared: FunctionDataType, hint?: IcebergType) {
  let id = 0;
  const type = resultType(parseFunctionType(declared), hint, () => ++id);
  return { type, value: (value: unknown) => resultValue(type, value) };
}
