import { IcebergError } from '../errors.js';
import { array, isArray, object, string } from '../metadata/schema/values.js';

export type FunctionReference =
  | string
  | readonly string[]
  | { catalog?: string | null; identifier: readonly string[] };

function name(value: unknown): string {
  const text = string(value, 'function name');
  if (!text || !text.isWellFormed()) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Iceberg function name');
  }
  return text;
}

function identifier(parts: readonly unknown[]): string[] {
  if (!parts.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'An Iceberg function identifier needs a name',
    );
  }
  return parts.map(name);
}

export function parseFunctionReference(value: unknown): FunctionReference {
  if (typeof value === 'string') {
    return name(value);
  }
  if (isArray(value)) {
    return identifier(value);
  }
  const raw = object(value, 'function reference');
  if (
    Object.keys(raw).some((key) => key !== 'catalog' && key !== 'identifier')
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid Iceberg function reference',
    );
  }
  const parts = identifier(array(raw.identifier, 'function identifier'));
  return raw.catalog === undefined
    ? { identifier: parts }
    : {
        catalog: raw.catalog === null ? null : name(raw.catalog),
        identifier: parts,
      };
}

export function builtInFunctionName(
  value: FunctionReference,
): string | undefined {
  if (typeof value === 'string') {
    return value;
  }
  if (isArray(value)) {
    return value.length === 1 ? name(value[0]) : undefined;
  }
  if (
    !('identifier' in value) ||
    (value.catalog != null && value.catalog !== 'iceberg_functions')
  ) {
    return;
  }
  return value.identifier.length === 1 ? value.identifier[0] : undefined;
}
