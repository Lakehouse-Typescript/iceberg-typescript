import { mainBranch } from '../../metadata/values.js';
import type { ReadRowField } from '../../rows/index.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import { randomUUID } from 'node:crypto';
import {
  assertUnprotectedDeleteFields,
  deletePayloadFields,
  projectDeletePayload,
} from './payload.js';
import { dataLocation, partitionDirectory } from '../../io/data-location.js';
import type { RowDeleteOptions } from './index.js';
import {
  equalityPartitionSource, historicalEqualityPartition,
} from './equality-partition.js';
import { columnPath, includePath } from '../../metadata/fields.js';
import type { ColumnReference } from '../../metadata/fields.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import type { WritableFileIO } from '../../io/file-io.js';
import {
  FileContent,
  hasPartitionSources,
} from '../../manifests/index.js';
import type {
  ContentFileDescriptor,
  Partition,
} from '../../manifests/index.js';
import {
  indexSchema,
  isUnpartitioned,
  object,
  schemaFor,
  specsFor,
  storedSnapshotRef,
} from '../../metadata/index.js';
import type {
  Field,
  PartitionSpec,
  Schema,
  TableMetadata,
} from '../../metadata/index.js';
import { fileMetricsWriter, hasBounds } from '../../metrics/index.js';
import { encodeRolledFiles, targetFileSize } from '../rolling-writer.js';
import { partitionKey } from '../../values/index.js';
import { copyWriteRow, copyWriteValue } from '../copy-row.js';
import { writeInput } from '../control.js';
import { requiresJavaCompatibleTruncate, validatePartitionWrite }
  from '../../metadata/layout.js';
import {
  assertWritableMetadata,
  cleanupFiles,
  defaultPartitionSpec,
  deleteFileFormat,
  rowPartitioner,
  writeFileFormat,
} from '../index.js';
import type { PreparedChange, Rows } from '../index.js';

export interface EqualityDeleteOptions extends RowDeleteOptions {
  partitionSpec?: 'current' | number;
  maxRowsPerFile?: number;
  payloadColumns?: readonly ColumnReference[];
}

function deleteRow(
  fields: Field[],
  row: Record<string, unknown>,
  allowExtraFields: boolean,
  read: ReadRowField,
): Record<string, unknown> {
  if (!allowExtraFields) {
    for (const name of Object.keys(row)) {
      if (!fields.some((field) => field.name === name)) {
        throw new IcebergError('INVALID_ARGUMENT', `Unknown field ${name}`);
      }
    }
  }
  return Object.fromEntries(
    fields.map((field) => {
      const value = read(row, field.name);
      if (value === undefined) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Missing equality key ${field.name}`,
        );
      }
      const projected =
        value != null &&
        typeof field.type !== 'string' &&
        field.type.type === 'struct'
          ? deleteRow(
              field.type.fields,
              object(value, field.name),
              allowExtraFields,
              read,
            )
          : value;
      return [field.name, projected];
    }),
  );
}

function selectEqualitySpec(
  table: TableMetadata,
  partitionSpec: EqualityDeleteOptions['partitionSpec'],
  scoped: boolean,
): PartitionSpec {
  const specs = specsFor(table);
  let spec: PartitionSpec | undefined;
  if (partitionSpec === 'current') {
    spec = defaultPartitionSpec(table);
  } else if (scoped) {
    spec = specs.find((item) => item['spec-id'] === partitionSpec);
  } else {
    spec =
      specs.find((item) => !item.fields.length) ??
      specs.find(isUnpartitioned);
  }
  if (!spec) {
    if (scoped) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown partition spec ${partitionSpec}`,
      );
    }
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'An unpartitioned spec is required for global equality deletes',
    );
  }
  if (scoped && isUnpartitioned(spec)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Partition-scoped equality deletes require a partitioned spec',
    );
  }
  return spec;
}

function equalityFieldReader() {
  // Route the delete and write its key using the same field values.
  const readFields = new Map<Record<string, unknown>, Map<string, unknown>>();
  const read: ReadRowField = (record, name) => {
    let fields = readFields.get(record);
    if (!fields) {
      fields = new Map();
      readFields.set(record, fields);
    }
    if (!fields.has(name)) {
      const value = Object.hasOwn(record, name) ? record[name] : undefined;
      fields.set(
        name,
        value instanceof Uint8Array || value instanceof Date
          ? copyWriteValue(value)
          : value,
      );
    }
    return fields.get(name);
  };
  return { read, readFields };
}

function equalityWriteLayout(
  table: TableMetadata,
  schema: Schema,
  columns: readonly ColumnReference[],
  payloadColumns: EqualityDeleteOptions['payloadColumns'],
) {
  const ids = new Set<number>();
  let fields: Field[] = [];
  if (!columns.length) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Choose distinct equality columns',
    );
  }
  for (const column of columns) {
    const path = columnPath(schema.fields, column);
    const leaf = path?.at(-1);
    if (
      !path ||
      !leaf ||
      typeof leaf.type !== 'string' ||
      !hasBounds(leaf.type) ||
      ['float', 'double'].includes(leaf.type)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid equality column ${String(column)}`,
      );
    }
    if (ids.has(leaf.id)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Choose distinct equality columns',
      );
    }
    ids.add(leaf.id);
    fields = includePath(fields, path);
  }
  const payload =
    payloadColumns &&
    deletePayloadFields(schema, payloadColumns);
  if (payloadColumns) {
    fields = deletePayloadFields(schema, payloadColumns, fields);
  }
  assertUnprotectedDeleteFields(table, fields);
  const keySchema: Schema = {
    type: 'struct',
    'schema-id': schema['schema-id'],
    fields,
  };
  const equalityIds = [...ids];
  return { fields, payload, keySchema, equalityIds, ids };
}

interface EqualityWriteGroups extends ReturnType<typeof equalityFieldReader> {
  io: WritableFileIO;
  table: TableMetadata;
  schema: Schema;
  encryption: EncryptionWriter | undefined;
  partition: ReturnType<typeof rowPartitioner>;
  partitionPath: ReturnType<typeof partitionDirectory>;
  location: ReturnType<typeof dataLocation>;
  scoped: boolean;
  max: number;
  rows: Rows;
  options: EqualityDeleteOptions;
}

async function writeEqualityGroups(
  {
    io, table, schema, encryption, partition, partitionPath, location, scoped,
    read, readFields, max, rows, options,
  }: EqualityWriteGroups,
  { fields, payload, keySchema, equalityIds, ids }:
    ReturnType<typeof equalityWriteLayout>,
): Promise<ContentFileDescriptor[]> {
  const format = deleteFileFormat(table, options.format);
  const target = targetFileSize(table.properties, true);
  const groups = new Map<
    string,
    { partition: Partition; keys: Record<string, unknown>[] }
  >();
  const files: ContentFileDescriptor[] = [];
  const order = table['sort-orders']?.find(
    (item) => item['order-id'] === table['default-sort-order-id'],
  );
  const fieldIds = payload ? new Set(indexSchema(keySchema).keys()) : ids;
  const metrics = fileMetricsWriter(schema, table.properties, order, {
    fieldIds,
    format,
    spec: defaultPartitionSpec(table),
  });
  let buffered = 0;
  const flush = async (): Promise<void> => {
    for (const { partition, keys } of groups.values()) {
      const directory = partitionPath(partition);
      for await (const {
        rows,
        bytes,
        keyMetadata,
        columnSizes,
        splitOffsets,
      } of encodeRolledFiles(
        keySchema,
        keys,
        format,
        table.properties,
        target,
        encryption,
        true,
      )) {
        const path = location(`${randomUUID()}-eq.${format}`, directory);
        const file: ContentFileDescriptor = {
          path,
          format: writeFileFormat[format],
          content: FileContent.EqualityDeletes,
          partition,
          recordCount: BigInt(rows.length),
          fileSize: BigInt(bytes.length),
          equalityIds,
          keyMetadata,
          splitOffsets,
          ...metrics(rows, columnSizes),
        };
        await io.write(path, bytes, options.signal);
        files.push(file);
      }
    }
    groups.clear();
    buffered = 0;
  };
  try {
    for await (const input of writeInput(rows, options.signal)) {
      const row = object(input, 'equality delete row');
      readFields.clear();
      const values = partition(row);
      if (payload) {
        projectDeletePayload(payload, row, read);
      }
      const key = partitionKey(values);
      const entry = groups.get(key) ?? {
        partition: copyWriteRow(values),
        keys: [],
      };
      entry.keys.push(
        copyWriteRow(
          deleteRow(fields, row, scoped || payload !== undefined, read),
        ),
      );
      groups.set(key, entry);
      if (++buffered >= max) {
        await flush();
      }
    }
    await flush();
  } catch (error) {
    await cleanupFiles(
      io,
      files.map((file) => file.path),
    );
    throw error;
  }
  return files;
}

export async function prepareEqualityDelete(
  io: WritableFileIO,
  table: TableMetadata,
  tableLocation: string,
  columns: readonly ColumnReference[],
  rows: Rows,
  options: EqualityDeleteOptions,
): Promise<PreparedChange | undefined> {
  if (table['format-version'] >= 4) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Iceberg v4 prohibits writing new equality deletes',
    );
  }
  const encryption = assertWritableMetadata(table, options.encryption);
  if (table['format-version'] < 2) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Equality deletes require Iceberg v2 or later',
    );
  }
  const ref = options.branch ?? mainBranch;
  if (ref !== mainBranch && storedSnapshotRef(table, ref)?.type !== 'branch') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${ref}`);
  }
  const scoped = options.partitionSpec !== undefined;
  const spec = selectEqualitySpec(table, options.partitionSpec, scoped);
  const schema = schemaFor(table);
  const historical = hasPartitionSources(schema, spec)
    ? undefined
    : await historicalEqualityPartition(io, table, spec, ref, options);
  const partitionSchema = historical?.layout.schema ?? schema;
  validatePartitionWrite(
    partitionSchema, spec, table['format-version'], undefined,
    requiresJavaCompatibleTruncate(table),
  );
  const { read, readFields } = equalityFieldReader();
  const resolve =
    table['format-version'] >= 3 ? options.transformResolver : undefined;
  const partition = rowPartitioner(
    partitionSchema,
    spec,
    equalityPartitionSource(spec, read, historical?.aliases),
    resolve,
  );
  const partitionPath = partitionDirectory(partitionSchema, spec, resolve);
  const location = dataLocation(table, tableLocation);
  const layout = equalityWriteLayout(
    table, schema, columns, options.payloadColumns,
  );
  const max = options.maxRowsPerFile ?? 100_000;
  if (!Number.isSafeInteger(max) || max < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'maxRowsPerFile must be a positive integer',
    );
  }
  const files = await writeEqualityGroups(
    { io, table, schema, encryption, partition, partitionPath, location, scoped,
      read, readFields, max, rows, options },
    layout,
  );
  if (!files.length) {
    return;
  }
  return {
    groups: [
      {
        content: ManifestContent.Deletes,
        spec,
        files,
        ...(historical && { historicalLayout: historical.layout }),
      },
    ],
    removed: [],
    created: files.map((file) => file.path),
    summary: {
      operation: 'delete',
      'added-delete-files': String(files.length),
      'added-equality-delete-files': String(files.length),
      'added-equality-deletes': String(
        files.reduce((count, file) => count + file.recordCount, 0n),
      ),
      'added-files-size': String(
        files.reduce((size, file) => size + file.fileSize, 0n),
      ),
    },
  };
}
