import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import type {
  Field, IcebergType, PartitionSpec, Schema, SortOrder, TableMetadata,
} from '../../metadata/index.js';
import { schemaForPartitionSpec, rowPartitioner } from '../index.js';
import { schemaFor, isUnpartitioned, lineageFields, transformSourceIds }
  from '../../metadata/index.js';
import { usesV4RootManifests, validateSortOrderWrite }
  from '../../metadata/partitioning/layout.js';
import {
  fieldPath,
  includePath,
  nestedValue,
} from '../../metadata/schema/fields.js';
import { missingValue } from '../../metadata/schema/field-values.js';
import {
  defaultNameMappingProperty,
  parseNameMapping,
} from '../../metadata/name-mapping.js';
import type { ContentFileDescriptor, DataFile, Partition }
  from '../../manifests/index.js';
import { FileContent } from '../../manifests/index.js';
import { boundMetrics, countMetrics, manifestMetricFields }
  from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import { fileMetricsCollector } from '../../metrics/index.js';
import {
  avroImportSchema, onFileRowCount, validateImportDefaults, type ReadProjection,
} from '../../io/read/projection.js';
import { prepareImportDefaultCheck, type ImportDefaultCheck }
  from './import-defaults.js';
import { fileReadTypeContext } from '../../io/read/types.js';
import { readRows } from '../../io/read/data-file.js';
import { fileRowCountCheck } from '../../io/checks/data-file-count.js';
import { identityPartitionValues } from '../../scan/planning/file-match.js';
import { partitionKey } from '../../values/index.js';
import type {
  DescribeDataFileOptions,
  DataFileDescriptor,
  DataFormat,
  AppendFilesOptions,
} from './types.js';
import { resolveFileLocation, dataFileLocation } from './locations.js';
import { dataFormat, specFor, count } from './descriptors.js';
import { rowOrdering } from '../sort.js';

export async function describeDataFile(
  io: FileIO,
  table: TableMetadata,
  path: string,
  options: DescribeDataFileOptions = {},
): Promise<DataFileDescriptor> {
  const { path: location, key: locationKey } = await resolveFileLocation(
    io,
    dataFileLocation(path),
  );
  const pathname = requiredValue(
    locationKey.split(/[?#]/, 1)[0],
    "describeDataFile split(/[?#]/, 1) element",
  );
  const format = dataFormat(
    options.format ??
      pathname.slice(pathname.lastIndexOf('.') + 1).toUpperCase(),
  );
  const spec = specFor(table, options.specId);
  const { source, file } = await inspectDataSource(
    io, location, format, options,
  );
  const { partition, recordCount, splitOffsets, metrics } =
    await inspectFileRows(source, table, file, spec, options);
  return {
    ...file,
    ...metrics,
    partition,
    recordCount,
    ...(splitOffsets !== undefined && { splitOffsets }),
    specId: spec['spec-id'],
  };
}

export async function verifyImportedDataFile(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  spec: PartitionSpec,
  options: AppendFilesOptions,
  trustFileMetadata: boolean,
): Promise<void> {
  const current = schemaFor(table);
  const validateDefaults = table['format-version'] >= 3 &&
    !options.allowMissingWriteDefaults && file.recordCount > 0n
    ? prepareImportDefaultCheck(
      current, file.path, identityPartitionValues(spec, file.partition),
    ) : undefined;
  const metrics = manifestMetricFields.some(([key]) => file[key] != null);
  const sortOrder = file.sortOrderId ? table['sort-orders']?.find((order) =>
    order['order-id'] === file.sortOrderId,
  ) : undefined;
  if (!file.columnFiles?.length && (trustFileMetadata ||
      (!metrics && !sortOrder && isUnpartitioned(spec)))) {
    return verifyImportedRows(io, table, file, spec, options, validateDefaults);
  }
  const { encryption, orc, signal, transformResolver } = options;
  const historical = schemaForPartitionSpec(table, spec) !== current;
  if (historical) {
    await verifyImportedRows(io, table, file, spec, options, validateDefaults);
  }
  const inspected = await inspectFileRows(io, table, file, spec, {
    ...(encryption && { encryption }),
    ...(orc && { orc }),
    signal,
    metrics: metrics && !trustFileMetadata,
    verifyImport: true,
    ...(!historical && validateDefaults && {
      [validateImportDefaults]: validateDefaults,
    }),
    ...(!trustFileMetadata && { verifyPartition: true }),
    ...(!trustFileMetadata && sortOrder && { sortOrder }),
    ...(transformResolver && { transformResolver }),
  });
  fileRowCountCheck(file)(inspected.recordCount);
  if (trustFileMetadata) {
    return;
  }
  if (partitionKey(file.partition) !== partitionKey(inspected.partition)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Partition does not match data in ${file.path}`,
    );
  }
  refreshImportedMetrics(file, inspected.metrics);
}

function refreshImportedMetrics(
  file: ContentFileDescriptor, measured?: Partial<ContentFileDescriptor>,
): void {
  for (const key of countMetrics) {
    if (file[key] != null) {
      file[key] = verifiedMetricValues(file[key], measured?.[key]);
    }
  }
  for (const key of boundMetrics) {
    if (file[key] != null) {
      file[key] = verifiedMetricValues(file[key], measured?.[key]);
    }
  }
}

async function verifyImportedRows(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  spec: PartitionSpec,
  options: AppendFilesOptions,
  validateDefaults: ImportDefaultCheck | undefined,
): Promise<void> {
  const schema = schemaFor(table);
  const identity = identityPartitionValues(spec, file.partition);
  const readOptions: ReadProjection = {
    ...inspectionReadOptions(table, file.path, options),
    identity,
    validationSchema: schema,
    [onFileRowCount]: fileRowCountCheck(file),
    ...(validateDefaults && { [validateImportDefaults]: validateDefaults }),
    ...requiredImportProjection(schema, [], identity),
  };
  for await (const _row of readRows(
    io, file, schema, readOptions, options.encryption,
  )) {
    options.signal?.throwIfAborted();
  }
}

type StoredSchemaValidator = NonNullable<
  ReadProjection['validateStoredSchema']
>;

function requiredImportProjection(
  schema: Schema,
  baseFields: Field[],
  identity?: ReadonlyMap<number, unknown>,
  validate?: StoredSchemaValidator,
): Pick<ReadProjection, 'validateStoredSchema' | 'resolveSchema'> {
  let fields = baseFields;
  return {
    validateStoredSchema(hasField, childIds, isRequired) {
      validate?.(hasField, childIds, isRequired);
      const fallback = identity ? { identity } : {};
      function needsRead(field: Field, parent: readonly number[]): boolean {
        const path = [...parent, field.id];
        if (!hasField(path)) {
          return field.required && missingValue(field, fallback) == null;
        }
        if (field.required && !isRequired(path)) {
          return true;
        }
        const { type } = field;
        return typeof type !== 'string' && (type.type === 'struct'
          ? type.fields.some((child) => needsRead(child, path))
          : hasRequiredCollectionValues(type));
      }
      fields = schema.fields.reduce(
        (selected, field) => needsRead(field, [])
          ? includePath(selected, [field]) : selected,
        baseFields,
      );
    },
    resolveSchema: () => fields.length ? { ...schema, fields } : null,
  };
}

function hasRequiredCollectionValues(type: IcebergType): boolean {
  if (typeof type === 'string') {
    return false;
  }
  switch (type.type) {
    case 'struct':
      return type.fields.some((field) =>
        field.required || hasRequiredCollectionValues(field.type));
    case 'list':
      return type['element-required'] ||
        hasRequiredCollectionValues(type.element);
    case 'map':
      return true;
  }
}

function verifiedMetricValues<Value>(
  supplied: ReadonlyMap<number, Value>,
  measured: ReadonlyMap<number, Value> | null | undefined,
): Map<number, Value> | null {
  if (!measured) {
    return null;
  }
  const result = new Map<number, Value>();
  for (const id of supplied.keys()) {
    const value = measured.get(id);
    if (value !== undefined) {
      result.set(id, value);
    }
  }
  return result.size ? result : null;
}

type InspectionOptions = DescribeDataFileOptions & {
  signal?: AbortSignal | undefined;
  verifyImport?: true;
  verifyPartition?: true;
  sortOrder?: SortOrder;
  [validateImportDefaults]?: ImportDefaultCheck;
};

function inspectionReadOptions(
  table: TableMetadata,
  path: string,
  options: Pick<DescribeDataFileOptions, 'orc'>,
): ReadProjection {
  const mapping = table.properties?.[defaultNameMappingProperty];
  return {
    [fileReadTypeContext]: { path, version: table['format-version'] },
    ...(mapping !== undefined && {
      nameMapping: parseNameMapping(mapping),
      [avroImportSchema]: schemaFor(table),
    }),
    ...(options.orc?.keyProvider && {
      orc: { keyProvider: options.orc.keyProvider },
    }),
  };
}

function partitionSourcePaths(schema: Schema, spec: PartitionSpec): Field[][] {
  return spec.fields
    .filter((field) => field.transform !== 'void')
    .flatMap(transformSourceIds)
    .map((id) => fieldPath(schema.fields, id))
    .filter((path) => path !== undefined);
}

function includeSortSources(
  table: TableMetadata, fields: Field[], sortOrder: SortOrder,
): Field[] {
  for (const id of sortOrder.fields.flatMap(transformSourceIds)) {
    if (fieldPath(fields, id)) {
      continue;
    }
    for (const historical of (table.schemas ?? []).toReversed()) {
      const path = fieldPath(historical.fields, id);
      if (path) {
        fields = includePath(fields, path);
        break;
      }
    }
  }
  return fields;
}

function inspectionProjection(
  table: TableMetadata,
  schema: Schema,
  spec: PartitionSpec,
  file: ContentFileDescriptor,
  options: InspectionOptions,
) {
  const verify = options.verifyPartition === true;
  const sources = verify ? partitionSourcePaths(schema, spec) : [];
  const lineage = verify || options.verifyImport
    ? [] : lineageFields(schema.fields, table['format-version']);
  const partitionOnly = table['format-version'] === 2 && verify &&
    options.metrics === false && !options.sortOrder;
  let fields: Field[];
  if (partitionOnly) {
    fields = sources.reduce<Field[]>(
      (result, source) => includePath(result, source), [],
    );
  } else if (options.sortOrder) {
    fields = includeSortSources(table, schema.fields, options.sortOrder);
  } else {
    fields = [...schema.fields, ...lineage];
  }
  const current = options.schemaId === undefined &&
    table['format-version'] >= 2 ? schemaFor(table) : schema;
  const readOptions: ReadProjection = {
    orcUnmaskedFieldIds: new Set(lineage.map((field) => field.id)),
    ...((current !== schema || partitionOnly) && { validationSchema: current }),
    ...(file.recordCount !== 0n && sources.length > 0 && {
      validateStoredSchema(hasField) {
        for (const source of sources) {
          if (source.at(-1)?.type !== 'unknown' &&
              !hasField(source.map(({ id }) => id))) {
            const path = source.map(({ name }) => name).join('.');
            throw new IcebergError(
              'INVALID_ARGUMENT',
              `Missing partition source ${path} in ${file.path}`,
            );
          }
        }
      },
    }),
  };
  if (partitionOnly && current === schema) {
    Object.assign(readOptions, requiredImportProjection(
      schema, fields, undefined, readOptions.validateStoredSchema,
    ));
  }
  return { projection: { ...schema, fields }, readOptions, lineage };
}

function sortOrderCheck(
  schema: Schema, order: SortOrder, path: string,
  resolve: DescribeDataFileOptions['transformResolver'],
  version: TableMetadata['format-version'],
) {
  validateSortOrderWrite(schema, order, version);
  const ordering = requiredValue(
    rowOrdering(schema, order, resolve),
    "sortOrderCheck lookup result",
  );
  let previous: readonly unknown[] | undefined;
  return (row: Row): void => {
    const key = ordering.key(row);
    if (previous && ordering.compare(previous, key) > 0) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Rows do not follow the sort order in ${path}`,
      );
    }
    previous = key;
  };
}

async function inspectFileRows(
  io: FileIO,
  table: TableMetadata,
  file: ContentFileDescriptor,
  spec: PartitionSpec,
  options: InspectionOptions,
) {
  const schema =
    options.schemaId === undefined
      ? schemaForPartitionSpec(table, spec)
      : schemaFor(table, options.schemaId);
  const rowPartition = options.verifyImport && !options.verifyPartition
    ? () => file.partition : rowPartitioner(
    schema,
    spec,
    nestedValue,
    table['format-version'] >= 3 ? options.transformResolver : undefined,
  );
  const verify = options.verifyPartition === true;
  const { projection, readOptions: projectionOptions, lineage } =
    inspectionProjection(table, schema, spec, file, options);
  const location = file.path;
  const verifySort = options.sortOrder &&
    sortOrderCheck(projection, options.sortOrder, location,
      options.transformResolver, table['format-version']);
  let splitOffsets: bigint[] | undefined;
  let metrics: ReturnType<typeof fileMetricsCollector> | undefined;
  let columnSizes: ReadonlyMap<number, bigint> | undefined;
  const order = table['sort-orders']?.find(
    (order) => order['order-id'] === table['default-sort-order-id'],
  );
  const readOptions: ReadProjection = {
    ...projectionOptions,
    ...inspectionReadOptions(table, location, options),
    ...(options[validateImportDefaults] && {
      [validateImportDefaults]: options[validateImportDefaults],
    }),
    includeColumnSizes: options.metrics !== false,
    onFileLayout(layout) {
      if (layout.splitOffsets?.length) {
        splitOffsets = layout.splitOffsets;
      }
      if (options.metrics === false) {
        return;
      }
      metrics = fileMetricsCollector(
        schema,
        table.properties,
        layout.fieldIds,
        nestedValue,
        spec,
        order,
        usesV4RootManifests(table),
      );
      columnSizes = layout.columnSizes;
    },
  };
  let tuple: Partition | undefined;
  let key: string | undefined;
  let recordCount = 0n;
  for await (const row of readRows(
    io,
    file,
    projection,
    readOptions,
    options.encryption,
  )) {
    options.signal?.throwIfAborted();
    if (lineage.some((field) => row[field.name] != null)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Imported data files must have unassigned row lineage',
      );
    }
    const partition = rowPartition(row);
    const next = partitionKey(partition);
    if (key !== undefined && key !== next) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Data file ${location} contains rows from multiple partitions`,
      );
    }
    tuple ??= partition;
    key ??= next;
    verifySort?.(row);
    recordCount++;
    metrics?.add(row);
  }
  if (
    !verify && !options.verifyImport && tuple === undefined &&
    spec.fields.some((field) => field.transform !== 'void')
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'An empty partitioned file requires a supplied partition tuple',
    );
  }
  return {
    partition: tuple ?? (verify ? file.partition : rowPartition({})),
    recordCount,
    splitOffsets,
    metrics: metrics?.finish(columnSizes),
  };
}

async function inspectDataSource(
  io: FileIO,
  location: string,
  format: DataFormat,
  options: DescribeDataFileOptions,
): Promise<{ source: FileIO; file: DataFile }> {
  const sourceSize = io.readRange && io.size;
  const bytes = sourceSize ? undefined : await io.read(location);
  const size = sourceSize
    ? await sourceSize.call(io, location)
    : BigInt(bytes?.length ?? 0);
  const file: DataFile = {
    path: location,
    format,
    content: FileContent.Data,
    fileSize: count(size, 'file size'),
    partition: {},
    recordCount: 0n,
    ...(options.keyMetadata && { keyMetadata: options.keyMetadata }),
  };
  if (file.fileSize === 0n) {
    throw new IcebergError('INVALID_ARGUMENT', 'File size must be positive');
  }
  const source: FileIO = bytes
    ? {
        read: async () => bytes,
        readRange: async (_path, offset, length) =>
          bytes.subarray(Number(offset), Number(offset) + length),
      }
    : io;
  return { source, file };
}
