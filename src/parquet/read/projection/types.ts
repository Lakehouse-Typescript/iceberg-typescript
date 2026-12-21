import { geospatialType } from '../../../geospatial/index.js';
import { parquetVectorType } from '../../vector.js';
import type { Field, Primitive } from '../../../metadata/index.js';
import {
  checkReadType,
  type FileReadTypeContext,
  type ReadField,
} from '../../../io/read/types.js';
import { parquetChildById, parquetListElement } from '../../schema.js';
import type { SchemaTree } from '../../types.js';
import { storedParquetPrimitive } from '../file/layout.js';

function legacyPrimitive(
  node: SchemaTree,
  target: Primitive,
): Primitive | undefined {
  const {
    type, type_length: width, logical_type: logical, converted_type: converted,
  } = node.element;
  if (type === 'INT96' && target.startsWith('timestamp')) {
    return target;
  }
  if (target === 'uuid' && type === 'FIXED_LEN_BYTE_ARRAY' && width === 16 &&
      !logical && !converted) {
    return 'uuid';
  }
  if (type === 'BYTE_ARRAY') {
    if (target === 'string' && !logical && !converted) {
      return 'string';
    }
    const geo = geospatialType(target);
    if (geo && (logical?.type === geo.type || (!logical && !converted))) {
      return target;
    }
  }
}

function parquetReadType(node: SchemaTree, target: ReadField['type']): string {
  const {
    type, logical_type: logical, converted_type: converted,
  } = node.element;
  if (typeof target === 'string') {
    const legacy = legacyPrimitive(node, target);
    if (legacy) {
      return legacy;
    }
  }
  switch (logical?.type ?? converted) {
    case 'FINITE_VECTOR': return parquetVectorType(node);
    case 'LIST': return 'list';
    case 'MAP': return 'map';
    case 'VARIANT': return 'variant';
    case 'FILE': return 'file';
    case 'ENUM':
    case 'JSON': return 'string';
    case 'BSON': return 'binary';
    case 'GEOMETRY': return 'geometry';
    case 'GEOGRAPHY': return 'geography';
  }
  if (type === undefined) {
    return 'struct';
  }
  if (type === 'INT96') {
    return 'INT96';
  }
  return storedParquetPrimitive(node);
}

function validateParquetField(
  node: SchemaTree | undefined,
  field: ReadField,
  file: FileReadTypeContext | undefined,
): void {
  const { type, path } = field;
  if (!node || type === 'unknown') {
    return;
  }
  const stored = parquetReadType(node, type);
  checkReadType('Parquet', stored, field, file);
  if (typeof type === 'string' || stored === 'unknown') {
    return;
  }
  switch (type.type) {
    case 'struct':
      validateParquetProjection(node, type.fields, file, path);
      break;
    case 'list': {
      const element = parquetListElement(node);
      if (element?.element.field_id === type['element-id']) {
        validateParquetField(element, {
          path: [...path, 'element'],
          id: type['element-id'],
          type: type.element,
        }, file);
      }
      break;
    }
    case 'map': {
      const [entry] = node.children;
      if (entry) {
        validateParquetField(parquetChildById(entry, type['key-id']), {
          path: [...path, 'key'], id: type['key-id'], type: type.key,
        }, file);
        validateParquetField(parquetChildById(entry, type['value-id']), {
          path: [...path, 'value'], id: type['value-id'], type: type.value,
        }, file);
      }
      break;
    }
  }
}

export function validateParquetProjection(
  node: SchemaTree,
  fields: readonly Field[],
  file: FileReadTypeContext | undefined,
  parent: readonly string[] = [],
): void {
  for (const { id, name, type } of fields) {
    validateParquetField(
      parquetChildById(node, id), { path: [...parent, name], id, type }, file,
    );
  }
}
