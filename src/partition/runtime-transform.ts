import type { Row } from '../rows/index.js';
import { IcebergError } from '../errors.js';
import type { valueForWrite } from '../metadata/schema/field-values.js';
import { fieldPath } from '../metadata/schema/fields.js';
import { isIcebergPrimitive } from '../metadata/schema/schema.js';
import { transformSourceIds } from '../metadata/partitioning/layout.js';
import type { Primitive, Schema, TransformSource } from '../metadata/index.js';
import { hasBounds } from '../metrics/bounds-values.js';
import { primitiveValue } from '../values/index.js';

export type TransformResolver = (
  name: string,
  sourceTypes: readonly Primitive[],
) =>
  | {
      type: Primitive;
      deterministic: true;
      evaluate(...values: unknown[]): unknown;
    }
  | undefined;

interface BoundTransform {
  type: Primitive;
  read(row: Row, readSource: typeof valueForWrite): unknown;
}

export function bindRuntimeTransform(
  schema: Schema,
  field: TransformSource & { transform: string },
  resolve?: TransformResolver,
): BoundTransform {
  const binding = tryBindRuntimeTransform(schema, field, resolve);
  if (!binding) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported partition or sort transform ${field.transform}`,
    );
  }
  return binding;
}

export function tryBindRuntimeTransform(
  schema: Schema,
  field: TransformSource & { transform: string },
  resolve?: TransformResolver,
): BoundTransform | undefined {
  if (!resolve) {
    return;
  }
  const { transform } = field;
  const sources = transformSourceIds(field).map((id) => {
    const path = fieldPath(schema.fields, id);
    const type = path?.at(-1)?.type;
    if (
      !path ||
      typeof type !== 'string' ||
      type === 'variant' ||
      type === 'file'
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing or invalid source ID ${id} for transform ${transform}`,
      );
    }
    return { path, type };
  });
  if (sources.length < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Missing source IDs for transform ${transform}`,
    );
  }
  const bound = resolve(
    transform,
    sources.map((source) => source.type),
  );
  if (!bound) {
    return;
  }
  const { type, deterministic } = bound;
  if (deterministic !== true || typeof bound.evaluate !== 'function') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Transform ${transform} must be deterministic`,
    );
  }
  if (
    typeof type !== 'string' ||
    !isIcebergPrimitive(type) ||
    !hasBounds(type)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Transform ${transform} must declare a comparable primitive result type`,
    );
  }
  return {
    type,
    read(row, readSource) {
      const values: unknown[] = [];
      for (const source of sources) {
        const value = readSource(row, source.path);
        if (value == null) {
          return null;
        }
        const normalized = primitiveValue(source.type, value);
        values.push(
          normalized instanceof Uint8Array
            ? Uint8Array.from(normalized)
            : normalized,
        );
      }
      const value = bound.evaluate(...values);
      if (value === undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Transform ${transform} must return a value or null`,
        );
      }
      if (value === null) {
        return null;
      }
      const normalized = primitiveValue(type, value);
      return normalized instanceof Uint8Array
        ? Uint8Array.from(normalized)
        : normalized;
    },
  };
}
