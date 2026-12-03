import { IcebergError } from '../errors.js';
import { asLong, object } from '../metadata/schema/values.js';
import type { Field, Primitive, StructType } from '../metadata/index.js';
import { resolveMetadataPath, validateMetadataPath }
  from '../metadata/location.js';

const children: readonly (readonly [string, Primitive])[] = [
  ['uri', 'string'],
  ['offset', 'long'],
  ['size', 'long'],
  ['content_type', 'string'],
  ['checksum', 'string'],
  ['inline', 'binary'],
];
const names = new Set<string>(children.map(([name]) => name));
const storedUris = new WeakMap<object, { resolved: string; stored: string }>();
export const fileChildCount = children.length;

export function fileFields(id: number): Field[] {
  return children.map(([name, type], index) => ({
    name,
    type,
    id: id + index + 1,
    required: false,
  }));
}

export function fileStruct(id: number): StructType {
  return { type: 'struct', fields: fileFields(id) };
}

function fileText(value: unknown, name: string): string | null {
  if (value != null && typeof value !== 'string') {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid file ${name}`);
  }
  return value ?? null;
}

export function fileValue(value: unknown): Record<string, unknown> {
  const input = object(value, 'file value');
  for (const name of Object.keys(input)) {
    if (!names.has(name)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown file field ${name}`);
    }
  }
  const { uri, checksum, inline } = input;
  const fileUri = fileText(uri, 'uri');
  if (fileUri) {
    validateMetadataPath(fileUri, 'INVALID_ARGUMENT');
  }
  const contentType = fileText(input.content_type, 'content_type');
  const fileChecksum = fileText(checksum, 'checksum');
  if (inline != null && !(inline instanceof Uint8Array)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid inline file bytes');
  }
  const offset =
    input.offset == null ? null : asLong(input.offset, 'file offset');
  const size = input.size == null ? null : asLong(input.size, 'file size');
  if (
    (offset !== null && (offset < 0n || size === null)) ||
    (size !== null && size < 0n) ||
    (!fileUri && (inline == null || offset !== null || size !== null))
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid file locator');
  }
  const original = storedUris.get(input);
  return {
    uri: original && original.resolved === fileUri ? original.stored : fileUri,
    offset,
    size,
    content_type: contentType,
    checksum: fileChecksum,
    inline: inline ?? null,
  };
}

export function retainFileUri(source: object, copy: object): void {
  const uri = storedUris.get(source);
  if (uri) {
    storedUris.set(copy, uri);
  }
}

export function readFileValue(
  value: unknown,
  tableLocation?: string,
  retainUri = false,
): Record<string, unknown> {
  const result = fileValue(value);
  if (
    tableLocation !== undefined &&
    typeof result.uri === 'string' &&
    result.uri
  ) {
    const stored = result.uri;
    const resolved = resolveMetadataPath(tableLocation, stored);
    if (retainUri && stored !== resolved) {
      storedUris.set(result, { resolved, stored });
    }
    result.uri = resolved;
  }
  return result;
}
