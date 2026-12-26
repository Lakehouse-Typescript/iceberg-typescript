import { catalogError } from '../../../errors.js';
import type { ContentFileDescriptor } from '../../../../manifests/index.js';
import {
  FileContent,
  partitionTypes,
  retainedSchemaForPartitionSpec,
} from '../../../../manifests/index.js';
import {
  partitionSpecsById,
  type DeepReadonly,
  type PartitionSpec,
  type Primitive,
  type Schema,
  type TableMetadata,
  validateSchema,
} from '../../../../metadata/index.js';
import { wireDefault } from '../../../../metadata/schema/wire-schema.js';
import { relativizeMetadataPath } from '../../../../metadata/location.js';
import { isKnownTransform } from '../../../../values/index.js';
import type {
  FileScanTask, PlannedFile,
} from '../../../../scan/planning/index.js';
import { wirePredicate } from '../../../rest/scan/predicate.js';

interface EncodedScanResult extends Record<string, unknown> {
  'file-scan-tasks': Record<string, unknown>[];
  'delete-files': Record<string, unknown>[];
}

function hex(value: Uint8Array): string {
  return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
    .toString('hex');
}

function wireMetric<T>(
  values: ReadonlyMap<number, T> | null | undefined,
  encode: (value: T) => unknown = (value) => value,
): { keys: number[]; values: unknown[] } | undefined {
  if (!values) {
    return;
  }
  const keys: number[] = [];
  const result: unknown[] = [];
  for (const [key, value] of values) {
    keys.push(key);
    result.push(encode(value));
  }
  return { keys, values: result };
}

function partitionWire(
  metadata: DeepReadonly<TableMetadata>,
  spec: DeepReadonly<PartitionSpec>,
  partition: ContentFileDescriptor['partition'],
): Record<string, unknown> {
  const known: PartitionSpec = {
    ...spec,
    fields: spec.fields
      .filter(({ transform }) => isKnownTransform(transform))
      .map((field) => field['source-ids'] === undefined
        ? { ...field }
        : { ...field, 'source-ids': [...field['source-ids']] }),
  };
  const sourceSchema = retainedSchemaForPartitionSpec(metadata, known);
  if (sourceSchema) {
    validateSchema(sourceSchema);
  }
  const types: ReadonlyMap<string, Primitive> = sourceSchema
    ? partitionTypes(sourceSchema, known)
    : new Map<string, Primitive>();
  return Object.fromEntries(spec.fields.map((field) => {
    const value = partition[field.name] ?? null;
    const type = types.get(field.name);
    return [
      String(field['field-id']),
      type === undefined ? value : wireDefault(type, value, true),
    ];
  }));
}

function contentName(content: FileContent): string {
  switch (content) {
    case FileContent.Data:
      return 'data';
    case FileContent.PositionDeletes:
      return 'position-deletes';
    case FileContent.EqualityDeletes:
      return 'equality-deletes';
  }
  throw catalogError('INVALID_METADATA', 'Unknown scan file content');
}

function wireContentStats(file: ContentFileDescriptor) {
  const stats: Record<string, unknown> = {};
  for (const [id, bytes] of file.totalBytes ?? []) {
    const count = file.valueCounts?.get(id);
    if (count === undefined || count <= 0n) {
      continue;
    }
    const average = bytes / count;
    if (average <= 0x7fffffff) {
      stats[String(id)] = { 'avg-value-size-in-bytes': Number(average) };
    }
  }
  return Object.keys(stats).length ? { 'content-stats': stats } : {};
}

function wireFileMetrics(file: ContentFileDescriptor) {
  return {
    ...(file.columnSizes != null && {
      'column-sizes': wireMetric(file.columnSizes),
    }),
    ...(file.valueCounts != null && {
      'value-counts': wireMetric(file.valueCounts),
    }),
    ...(file.nullCounts != null && {
      'null-value-counts': wireMetric(file.nullCounts),
    }),
    ...(file.nanCounts != null && {
      'nan-value-counts': wireMetric(file.nanCounts),
    }),
    ...(file.lowerBounds != null && {
      'lower-bounds': wireMetric(file.lowerBounds, hex),
    }),
    ...(file.upperBounds != null && {
      'upper-bounds': wireMetric(file.upperBounds, hex),
    }),
  };
}

function wireFileDetails(
  file: ContentFileDescriptor,
  path: (value: string) => string,
  relativePaths: boolean,
) {
  // Native v4 data tasks must distinguish no overlays from an omitted list.
  const columns = file.columnFiles ??
    (relativePaths && file.content === FileContent.Data ? [] : undefined);
  return {
    ...(file.keyMetadata != null && { 'key-metadata': hex(file.keyMetadata) }),
    ...(file.splitOffsets != null && { 'split-offsets': file.splitOffsets }),
    ...(file.equalityIds != null && { 'equality-ids': file.equalityIds }),
    ...(file.sortOrderId !== undefined && {
      'sort-order-id': file.sortOrderId,
    }),
    ...(file.firstRowId != null && { 'first-row-id': file.firstRowId }),
    ...(file.referencedDataFile != null && {
      'referenced-data-file': path(file.referencedDataFile),
    }),
    ...(file.contentOffset != null && { 'content-offset': file.contentOffset }),
    ...(file.contentSize != null && {
      'content-size-in-bytes': file.contentSize,
    }),
    ...(columns && {
      'column-files': columns.map((column) => ({
        location: path(column.location),
        'file-format': column.fileFormat,
        'field-ids': column.fieldIds,
        'file-size-in-bytes': column.fileSize,
        ...(column.keyMetadata && { 'key-metadata': hex(column.keyMetadata) }),
      })),
    }),
  };
}

function wireContentFile(
  metadata: DeepReadonly<TableMetadata>,
  file: ContentFileDescriptor,
  specId: number,
  dataSequenceNumber?: bigint,
  fileSequenceNumber?: bigint | null,
  relativePaths = false,
): Record<string, unknown> {
  const spec = partitionSpecsById(metadata).get(specId);
  if (!spec) {
    throw catalogError(
      'INVALID_METADATA', `Unknown scan partition spec ${specId}`,
    );
  }
  const path = (value: string) => relativePaths
    ? relativizeMetadataPath(metadata.location, value)
    : value;
  return {
    'file-path': path(file.path),
    'file-format': file.format,
    content: contentName(file.content),
    'spec-id': specId,
    partition: partitionWire(metadata, spec, file.partition),
    'record-count': file.recordCount,
    'file-size-in-bytes': file.fileSize,
    ...wireFileMetrics(file),
    ...wireFileDetails(file, path, relativePaths),
    ...wireContentStats(file),
    ...(dataSequenceNumber !== undefined && {
      'data-sequence-number': dataSequenceNumber,
    }),
    ...(fileSequenceNumber != null && {
      'file-sequence-number': fileSequenceNumber,
    }),
  };
}

export function wireTasks(
  metadata: DeepReadonly<TableMetadata>,
  schema: Schema,
  tasks: readonly FileScanTask[],
  caseSensitive: boolean,
  relativePaths: boolean,
): EncodedScanResult {
  const deleteFiles: Record<string, unknown>[] = [];
  const deleteIndexes = new Map<string, number>();
  const fileScanTasks = tasks.map((task) => {
    const references = task.deletes.map((deletion: PlannedFile) => {
      const key = [
        deletion.file.path,
        deletion.file.contentOffset === undefined
          ? ''
          : String(deletion.file.contentOffset),
        deletion.file.contentSize === undefined
          ? ''
          : String(deletion.file.contentSize),
      ].join('\0');
      let index = deleteIndexes.get(key);
      if (index === undefined) {
        index = deleteFiles.length;
        deleteIndexes.set(key, index);
        deleteFiles.push(wireContentFile(
          metadata,
          deletion.file,
          deletion.specId,
          deletion.dataSequenceNumber,
          deletion.fileSequenceNumber,
          relativePaths,
        ));
      }
      return index;
    });
    const result: Record<string, unknown> = {
      'data-file': wireContentFile(
        metadata,
        task.file,
        task.specId,
        task.dataSequenceNumber,
        task.fileSequenceNumber,
        relativePaths,
      ),
      start: task.range?.start ?? 0n,
      length: task.range?.length ?? task.file.fileSize,
      'data-sequence-number': task.dataSequenceNumber,
      'delete-file-references': references,
    };
    if (task.residual) {
      const residual = wirePredicate(
        schema,
        task.residual,
        false,
        'current',
        caseSensitive,
      );
      if (residual === undefined) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'Scan residual cannot be represented in the REST protocol',
        );
      }
      result['residual-filter'] = residual;
    }
    return result;
  });
  return { 'file-scan-tasks': fileScanTasks, 'delete-files': deleteFiles };
}

export function projectTaskStats(
  task: FileScanTask,
  ids: ReadonlySet<number>,
): FileScanTask {
  const project = (file: ContentFileDescriptor): ContentFileDescriptor => {
    const select = <Value>(map: Map<number, Value> | null) => {
      if (map === null) {
        return null;
      }
      return new Map([...map].filter(([id]) => ids.has(id)));
    };
    return {
      ...file,
      ...(file.columnSizes !== undefined && {
        columnSizes: select(file.columnSizes),
      }),
      ...(file.valueCounts !== undefined && {
        valueCounts: select(file.valueCounts),
      }),
      ...(file.nullCounts !== undefined && {
        nullCounts: select(file.nullCounts),
      }),
      ...(file.nanCounts !== undefined && {
        nanCounts: select(file.nanCounts),
      }),
      ...(file.totalBytes !== undefined && {
        totalBytes: select(file.totalBytes),
      }),
      ...(file.lowerBounds !== undefined && {
        lowerBounds: select(file.lowerBounds),
      }),
      ...(file.upperBounds !== undefined && {
        upperBounds: select(file.upperBounds),
      }),
    };
  };
  return {
    ...task,
    file: project(task.file),
    deletes: task.deletes.map((deletion) => ({
      ...deletion,
      file: project(deletion.file),
    })),
  };
}
