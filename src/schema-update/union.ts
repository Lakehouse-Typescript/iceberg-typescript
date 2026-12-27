import { isDeepStrictEqual } from 'node:util';
import { IcebergError } from '../errors.js';
import { fileChildCount } from '../values/file-value.js';
import { allowsPrimitivePromotion } from '../values/index.js';
import type {
  Field,
  FormatVersion,
  IcebergType,
} from '../metadata/index.js';
import { rekeyDefault } from './defaults.js';
import { assignFieldIds, assignTypeIds } from './field-ids.js';
import { fieldLookup } from './locate.js';

type UnionContext = {
  version: FormatVersion;
  nextId: () => number;
  caseSensitive: boolean;
};

function unionNestedTypes(
  before: Exclude<IcebergType, string>,
  incoming: Exclude<IcebergType, string>,
  context: UnionContext,
): IcebergType | undefined {
  if (before.type === 'struct' && incoming.type === 'struct') {
    return {
      ...before,
      fields: unionFields(before.fields, incoming.fields, context),
    };
  }
  if (before.type === 'list' && incoming.type === 'list') {
    return {
      ...before,
      element: unionTypes(
        before.element,
        incoming.element,
        before['element-id'],
        context,
      ),
      'element-required':
        before['element-required'] && incoming['element-required'],
    };
  }
  if (before.type === 'map' && incoming.type === 'map') {
    if (
      !isDeepStrictEqual(
        before.key,
        unionTypes(before.key, incoming.key, before['key-id'], context),
      )
    ) {
      throw new IcebergError('INVALID_OPERATION', 'Cannot change a map key');
    }
    return {
      ...before,
      value: unionTypes(
        before.value,
        incoming.value,
        before['value-id'],
        context,
      ),
      'value-required':
        before['value-required'] && incoming['value-required'],
    };
  }
}

function unionTypes(
  before: IcebergType,
  incoming: IcebergType,
  id: number,
  context: UnionContext,
): IcebergType {
  const { version, nextId } = context;
  if (before === 'unknown' && incoming === 'file' && version >= 4) {
    for (let offset = 1; offset <= fileChildCount; offset++) {
      if (nextId() !== id + offset) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          `File field ID ${id} requires six unassigned IDs after it`,
        );
      }
    }
    return incoming;
  }
  if (typeof before === 'string' && typeof incoming === 'string') {
    if (allowsPrimitivePromotion(incoming, before, version)) {
      return before;
    }
    if (allowsPrimitivePromotion(before, incoming, version)) {
      return incoming;
    }
  }
  if (before === 'unknown' && incoming !== 'file' && version >= 3) {
    return assignTypeIds(incoming, nextId);
  }
  if (incoming === 'unknown' && version >= 3) {
    return before;
  }
  if (typeof before !== 'string' && typeof incoming !== 'string') {
    const nested = unionNestedTypes(before, incoming, context);
    if (nested) {
      return nested;
    }
  }
  const name = (type: IcebergType) =>
    typeof type === 'string' ? type : type.type;
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Cannot union incompatible types ${name(before)} and ${name(incoming)}`,
  );
}

export function unionFields(
  before: readonly Field[],
  incoming: readonly Field[],
  context: UnionContext,
): Field[] {
  const findField = fieldLookup(before, context.caseSensitive);
  const updates = new Map<string, Field>();
  const additions: Field[] = [];
  for (const field of incoming) {
    const old = findField(field.name);
    if (!old) {
      additions.push(field);
      continue;
    }
    const type = unionTypes(old.type, field.type, old.id, context);
    const result: Field = {
      ...old,
      type,
      required: old.required && field.required,
    };
    if (field.doc !== undefined) {
      result.doc = field.doc;
    }
    if (old['initial-default'] !== undefined) {
      result['initial-default'] = rekeyDefault(
        old.type,
        type,
        old['initial-default'],
      );
    }
    if (field['write-default'] != null) {
      result['write-default'] = rekeyDefault(
        field.type,
        type,
        field['write-default'],
        context,
      );
    } else if (old['write-default'] !== undefined) {
      result['write-default'] = rekeyDefault(
        old.type,
        type,
        old['write-default'],
      );
    }
    updates.set(old.name, result);
  }
  return [
    ...before.map((field) => updates.get(field.name) ?? field),
    ...additions.map((field) =>
      assignFieldIds({ ...field, required: false }, context.nextId),
    ),
  ];
}
