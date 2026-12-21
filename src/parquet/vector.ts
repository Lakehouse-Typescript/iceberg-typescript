import { IcebergError } from '../errors.js';
import type { VectorElement, VectorType } from '../metadata/index.js';
import type { SchemaElement, SchemaTree } from './types.js';
import { parquetListElement } from './schema.js';

export function vectorParquetElement(element: VectorElement): SchemaElement {
  const base: Pick<SchemaElement, 'name' | 'repetition_type'> = {
    name: 'element', repetition_type: 'REQUIRED',
  };
  switch (element) {
    case 'int8':
    case 'int16':
      return {
        ...base, type: 'INT32',
        logical_type: { type: 'INTEGER', isSigned: true,
          bitWidth: element === 'int8' ? 8 : 16 },
        converted_type: element === 'int8' ? 'INT_8' : 'INT_16',
      };
    case 'int32': return { ...base, type: 'INT32' };
    case 'int64': return { ...base, type: 'INT64' };
    case 'float16':
      return { ...base, type: 'FIXED_LEN_BYTE_ARRAY', type_length: 2,
        logical_type: { type: 'FLOAT16' } };
    case 'float32': return { ...base, type: 'FLOAT' };
    case 'float64': return { ...base, type: 'DOUBLE' };
  }
}

export function parquetVectorType(node: SchemaTree): VectorType {
  const logical = node.element.logical_type;
  const element = parquetListElement(node);
  const repeated = node.children[0];
  if (
    logical?.type !== 'FINITE_VECTOR' || node.element.type !== undefined ||
    node.children.length !== 1 || repeated?.element.name !== 'list' ||
    repeated.element.repetition_type !== 'REPEATED' ||
    !element || element.element.name !== 'element' ||
    element.element.repetition_type !== 'REQUIRED' || element.children.length
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet finite vector');
  }
  const kind = parquetVectorElementType(element.element);
  if (!kind) {
    throw new IcebergError(
      'CORRUPT_DATA', 'Invalid Parquet vector element type',
    );
  }
  return `vector(${kind}, ${logical.numElements})`;
}

function parquetVectorElementType(
  element: SchemaElement,
): VectorElement | undefined {
  const { type, logical_type: annotation, type_length: length,
    converted_type: convertedType } = element;
  switch (type) {
    case 'INT32':
      if (!annotation && !convertedType) {
        return 'int32';
      }
      if (annotation?.type === 'INTEGER' && annotation.isSigned) {
        switch (annotation.bitWidth) {
          case 8: return 'int8';
          case 16: return 'int16';
          case 32: return 'int32';
        }
      }
      return;
    case 'INT64':
      if (!annotation || (annotation.type === 'INTEGER' &&
        annotation.isSigned && annotation.bitWidth === 64)) {
        return 'int64';
      }
      return;
    case 'FIXED_LEN_BYTE_ARRAY':
      return length === 2 && annotation?.type === 'FLOAT16'
        ? 'float16' : undefined;
    case 'FLOAT': return !annotation && !convertedType ? 'float32' : undefined;
    case 'DOUBLE':
      return !annotation && !convertedType ? 'float64' : undefined;
  }
}
