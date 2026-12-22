import { IcebergError } from '../../errors.js';
import type { DeepReadonly, IcebergType, Schema } from '../types.js';

// Schema validation and several readers traverse nested types recursively.
const maximumSchemaDepth = 256;

export function assertSchemaDepth(depth: number): void {
  if (depth > maximumSchemaDepth) {
    throw new IcebergError('DATA_SIZE_LIMIT', 'Schema is too deeply nested');
  }
}

export function assertSchemaNesting(schema: DeepReadonly<Schema>): void {
  const pending: { type: DeepReadonly<IcebergType>; depth: number }[] =
    schema.fields.map(({ type }) => ({ type, depth: 1 }));
  while (pending.length) {
    const current = pending.pop();
    if (!current) {
      continue;
    }
    const { type, depth } = current;
    assertSchemaDepth(depth);
    if (typeof type === 'string') {
      continue;
    }
    if (type.type === 'struct') {
      for (const field of type.fields) {
        pending.push({ type: field.type, depth: depth + 1 });
      }
    } else if (type.type === 'list') {
      pending.push({ type: type.element, depth: depth + 1 });
    } else if (type.type === 'map') {
      pending.push({ type: type.key, depth: depth + 1 });
      pending.push({ type: type.value, depth: depth + 1 });
    }
  }
}
