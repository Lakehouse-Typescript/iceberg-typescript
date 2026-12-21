import { fileFields } from '../../values/file-value.js';
import { IcebergError } from '../../errors.js';
import { geospatialType } from '../../geospatial/index.js';
import { isVectorType, requireVectorParts }
  from '../../metadata/schema/vector.js';
import type { Field } from '../../metadata/index.js';
import { firstMappedField, type NameMappingField }
  from '../../metadata/name-mapping.js';
import type { AvroReadProjection } from '../../io/read/projection.js';
import {
  checkReadType,
  fileReadTypeContext,
  type ReadField,
} from '../../io/read/types.js';
import { avroPrimitiveType } from '../schema/primitive-type.js';
import { avroVectorElement } from '../schema/vector.js';
import type { AvroNode, avroNodeResolver } from '../schema/index.js';
import {
  fieldsById,
  findMapping,
  incomingField,
} from '../records/stored-fields.js';

type ResolveNode = ReturnType<typeof avroNodeResolver>;

export function avroMapFields(
  node: ResolveNode,
  from: AvroNode,
  keyId: number,
  valueId: number,
  mapping: NameMappingField[] | undefined,
) {
  const keyMapping = findMapping(mapping, keyId);
  const valueMapping = findMapping(mapping, valueId);
  const pair =
    from.type === 'array' && from.items ? node(from.items, from) : undefined;
  const fields = pair?.fields ?? [];
  const lookup = (id: number, alias?: NameMappingField) =>
    fields.find((field) => field['field-id'] === id) ??
    firstMappedField(alias, (name) =>
      fields.find((field) => field.name === name),
    );
  return {
    pair,
    key: lookup(keyId, keyMapping),
    value: lookup(valueId, valueMapping),
    keyMapping,
    valueMapping,
  };
}

function avroReadType(node: AvroNode, target: ReadField['type']): string {
  switch (node.type) {
    case 'record':
      if (node.logicalType === 'variant') {
        return 'variant';
      }
      return target === 'file' ? 'file' : 'struct';
    case 'array':
      if (typeof target === 'string' && isVectorType(target)) {
        const element = requireVectorParts(target).element;
        const expected = avroVectorElement(element);
        if (node.items === expected) {
          return target;
        }
      }
      return node.logicalType === 'map' ? 'map' : 'list';
    case 'map':
      return 'map';
    case 'enum':
      return 'string';
  }
  const stored = avroPrimitiveType(node);
  if (target === 'uuid' && stored === 'fixed[16]') {
    return 'uuid';
  }
  if (stored === 'binary' && typeof target === 'string' &&
      geospatialType(target)) {
    return target;
  }
  if (
    node.type === 'long' &&
    ((node.logicalType === 'timestamp-millis' && target === 'timestamptz_ns') ||
      (node.logicalType === 'local-timestamp-millis' &&
        target === 'timestamp_ns'))
  ) {
    return target;
  }
  return stored;
}

interface AvroReadContext {
  node: ResolveNode;
  options: AvroReadProjection;
  requirePhysicalIds?: true;
}

function rejectMappedId(
  context: AvroReadContext,
  storedId: unknown,
  path: readonly string[],
): void {
  if (storedId === undefined) {
    const file = context.options[fileReadTypeContext]?.path;
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Avro import requires a field ID for ${path.join('.')}${
        file ? ` in ${file}` : ''} when the file already contains field IDs`,
    );
  }
}

function validateAvroMap(
  context: AvroReadContext,
  from: AvroNode,
  { type, path }: ReadField,
  mapping: NameMappingField[] | undefined,
): void {
  if (typeof type === 'string' || type.type !== 'map') {
    return;
  }
  const keyId = type['key-id'];
  const valueId = type['value-id'];
  const { node } = context;
  const { pair, key, value, keyMapping, valueMapping } = avroMapFields(
    node, from, keyId, valueId, mapping,
  );
  const keyPath = [...path, 'key'];
  const valuePath = [...path, 'value'];
  if (pair && key && value) {
    if (context.requirePhysicalIds) {
      rejectMappedId(context, key['field-id'], keyPath);
      rejectMappedId(context, value['field-id'], valuePath);
    }
    validateAvroField(context, node(key.type, pair),
      { path: keyPath, id: keyId, type: type.key }, keyMapping?.fields,
    );
    validateAvroField(context, node(value.type, pair), {
      path: valuePath, id: valueId, type: type.value,
    }, valueMapping?.fields);
  } else if (from.type === 'map' && from.values &&
      (from['key-id'] ?? keyMapping?.['field-id']) === keyId &&
      (from['value-id'] ?? valueMapping?.['field-id']) === valueId) {
    if (context.requirePhysicalIds) {
      rejectMappedId(context, from['key-id'], keyPath);
      rejectMappedId(context, from['value-id'], valuePath);
    }
    validateAvroField(context, node('string', from),
      { path: keyPath, id: keyId, type: type.key }, keyMapping?.fields,
    );
    validateAvroField(context, node(from.values, from), {
      path: valuePath, id: valueId, type: type.value,
    }, valueMapping?.fields);
  }
}

function validateAvroField(
  context: AvroReadContext,
  from: AvroNode,
  field: ReadField,
  mapping: NameMappingField[] | undefined,
): void {
  const { type, path, id } = field;
  if (type === 'unknown') {
    return;
  }
  const stored = avroReadType(from, type);
  checkReadType('Avro', stored, field, context.options[fileReadTypeContext]);
  if (stored === 'unknown') {
    return;
  }
  if (type === 'file') {
    validateAvroProjection(context, from, fileFields(id), mapping, path);
  }
  if (typeof type === 'string') {
    return;
  }
  switch (type.type) {
    case 'struct':
      validateAvroProjection(context, from, type.fields, mapping, path);
      break;
    case 'list':
      if (from.items) {
        const elementId = type['element-id'];
        const elementMapping = findMapping(mapping, elementId);
        const elementPath = [...path, 'element'];
        if (context.requirePhysicalIds && elementMapping) {
          rejectMappedId(context, from['element-id'], elementPath);
        }
        validateAvroField(context, context.node(from.items, from), {
          path: elementPath, id: elementId, type: type.element,
        }, elementMapping?.fields);
      }
      break;
    case 'map':
      validateAvroMap(context, from, field, mapping);
      break;
  }
}

export function validateAvroProjection(
  context: AvroReadContext,
  writer: AvroNode,
  fields: readonly Field[],
  mapping: NameMappingField[] | undefined,
  parent: readonly string[] = [],
): void {
  const byId = fieldsById(writer);
  const resolution = context.requirePhysicalIds ? {} : context.options;
  for (const { id, name, type } of fields) {
    const alias = findMapping(mapping, id);
    const from = incomingField(writer, byId, id, alias, resolution);
    if (from) {
      const path = [...parent, name];
      if (context.requirePhysicalIds && type !== 'unknown') {
        rejectMappedId(context, from['field-id'], path);
      }
      validateAvroField(context, context.node(from.type, writer),
        { path, id, type }, alias?.fields,
      );
    }
  }
}
