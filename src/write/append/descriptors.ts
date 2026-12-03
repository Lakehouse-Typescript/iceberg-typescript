import { INT_MAX } from '../../metadata/schema/values.js';
import { boundMetrics, countMetrics } from '../../manifests/wire.js';
import { isDataFormat } from '../../io/files/formats.js';
import { IcebergError } from '../../errors.js';
import { validateSortOrderWrite } from '../../metadata/partitioning/layout.js';
import type {
  TableMetadata,
  PartitionSpec,
  LongLike,
  Primitive,
} from '../../metadata/index.js';
import { defaultPartitionSpec, schemaForPartitionSpec }
  from '../index.js';
import { specsFor, asLong, object, schemaFor } from '../../metadata/index.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { TransformResolver } from '../../partition/runtime-transform.js';
import { FileContent, partitionTypes } from '../../manifests/index.js';
import { primitiveValue } from '../../values/index.js';
import { writeInput } from '../control.js';
import type {
  DataFormat,
  DataFiles,
  ResolvedDataFile,
  ManifestPaths,
} from './types.js';

export function dataFormat(format: string): DataFormat {
  if (isDataFormat(format)) {
    return format;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    `Unsupported data file format ${format}`,
  );
}

export function specFor(table: TableMetadata, id?: number): PartitionSpec {
  if (id === undefined) {
    return defaultPartitionSpec(table);
  }
  const spec = specsFor(table).find((spec) => spec['spec-id'] === id);
  if (!spec) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown data file partition spec ${id}`,
    );
  }
  return spec;
}

export function count(value: LongLike, name: string): bigint {
  const number = asLong(value, name);
  if (number < 0n) {
    throw new IcebergError('INVALID_ARGUMENT', `${name} must be nonnegative`);
  }
  return number;
}

function validateMetrics(file: ContentFileDescriptor): void {
  for (const key of countMetrics) {
    const metrics = file[key];
    if (metrics == null) {
      continue;
    }
    if (!(metrics instanceof Map)) {
      throw new IcebergError('INVALID_ARGUMENT', `${key} must be a map`);
    }
    file[key] = new Map(
      [...metrics].map(([id, value]) => [fieldId(id), count(value, key)]),
    );
  }
  for (const key of boundMetrics) {
    const bounds = file[key];
    if (bounds == null) {
      continue;
    }
    if (!(bounds instanceof Map)) {
      throw new IcebergError('INVALID_ARGUMENT', `${key} must be a map`);
    }
    for (const [id, bytes] of bounds) {
      fieldId(id);
      if (!(bytes instanceof Uint8Array)) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `${key} values must be byte arrays`,
        );
      }
    }
  }
}

function fieldId(id: number): number {
  if (!Number.isInteger(id) || id <= 0 || id > INT_MAX) {
    throw new IcebergError('INVALID_ARGUMENT', `Invalid field ID ${id}`);
  }
  return id;
}

export function descriptor(
  table: TableMetadata,
  input: ResolvedDataFile,
  spec: PartitionSpec,
  path: string,
  storedTypes?: ReadonlyMap<string, Primitive>,
  resolve?: TransformResolver,
): ContentFileDescriptor {
  const { specId: _specId, ...data } = input;
  if (
    (data.content !== undefined && data.content !== FileContent.Data) ||
    ('equalityIds' in data && data.equalityIds != null) ||
    ('referencedDataFile' in data && data.referencedDataFile != null) ||
    ('contentOffset' in data && data.contentOffset != null) ||
    ('contentSize' in data && data.contentSize != null)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Only data files can be appended',
    );
  }
  const tuples = object(data.partition ?? {}, 'data file partition');
  const types =
    storedTypes ??
    partitionTypes(schemaForPartitionSpec(table, spec), spec, resolve);
  for (const key of Object.keys(tuples)) {
    if (!types.has(key)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unexpected partition field ${key}`,
      );
    }
  }
  const partition = Object.fromEntries(
    spec.fields.map((field) => {
      const name = field.name;
      const value = Object.hasOwn(tuples, name) ? tuples[name] : undefined;
      if (field.transform === 'void') {
        if (value != null) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Void partition field ${name} must be null`,
          );
        }
        return [name, null];
      }
      if (value === undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Missing partition field ${name}`,
        );
      }
      const type = types.get(name);
      if (!type) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Unknown partition field ${name}`,
        );
      }
      return [name, value === null ? null : primitiveValue(type, value)];
    }),
  );
  const file: ContentFileDescriptor = {
    ...data,
    path,
    format: dataFormat(data.format),
    content: FileContent.Data,
    partition,
    firstRowId: null,
    recordCount: count(data.recordCount, 'record count'),
    fileSize: count(data.fileSize, 'file size'),
  };
  if (file.fileSize === 0n) {
    throw new IcebergError('INVALID_ARGUMENT', 'File size must be positive');
  }
  if (file.keyMetadata != null && !(file.keyMetadata instanceof Uint8Array)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Data file key metadata must be a byte array',
    );
  }
  if (file.sortOrderId != null && file.sortOrderId !== 0) {
    const order = table['sort-orders']?.find(
      (order) => order['order-id'] === file.sortOrderId,
    );
    if (!order) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown data file sort order ${file.sortOrderId}`,
      );
    }
    if (table['format-version'] === 1) {
      validateSortOrderWrite(schemaFor(table), order, 1);
    }
  }
  if (file.splitOffsets != null) {
    let previous = -1n;
    file.splitOffsets = file.splitOffsets.map((raw) => {
      const offset = count(raw, 'split offset');
      if (offset <= previous || offset >= file.fileSize) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid split offset ${offset}`,
        );
      }
      previous = offset;
      return offset;
    });
  }
  validateMetrics(file);
  return file;
}

export async function collectDataFiles(
  table: TableMetadata,
  files: DataFiles,
  signal?: AbortSignal,
): Promise<ResolvedDataFile[]> {
  const descriptors: ResolvedDataFile[] = [];
  const defaultId = defaultPartitionSpec(table)['spec-id'];
  for await (const file of writeInput(files, signal)) {
    descriptors.push({
      ...structuredClone(file),
      specId: file.specId ?? defaultId,
    });
  }
  return descriptors;
}

export async function collectManifestPaths(
  paths: ManifestPaths,
  signal?: AbortSignal,
): Promise<string[]> {
  const locations: string[] = [];
  for await (const path of writeInput(paths, signal)) {
    locations.push(path);
  }
  return locations;
}
