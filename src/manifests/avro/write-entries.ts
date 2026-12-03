import { requiredValue } from '../../required-value.js';
import {
  EntryStatus, FileContent, ManifestContent, manifestContentForFile,
  isEntryStatus, manifestField, manifestMetricFields,
} from '../wire.js';
import type {
  Primitive,
  FormatVersion,
  Schema,
  PartitionSpec,
} from '../../metadata/index.js';
import type { AvroSchema, AvroCompression } from '../../avro/index.js';
import {
  record,
  avroField,
  avroFieldNames,
} from '../../avro/records/schema.js';
import { avroType } from '../../avro/table/schema.js';
import { prepareAvroWriter } from '../../avro/container/index.js';
import {
  ambiguousUuidBounds,
  uuidBytes,
  signedBytes,
  decimalValue,
  primitiveValue,
} from '../../values/index.js';
import { decimalByteWidth } from '../../values/conversion.js';
import { decimalParts, indexSchema } from '../../metadata/schema/schema.js';
import { validateSchemaVersion } from '../../metadata/schema/field-values.js';
import { qualifiedMetadataPath } from '../../metadata/location.js';
import { stringifyIcebergJson } from '../../metadata/json.js';
import { IcebergError } from '../../errors.js';
import { wireSchema } from '../../metadata/schema/wire-schema.js';
import { avroMetrics } from './file-metrics.js';
import { intMap, list, bytesForAvro } from './field-encoding.js';
import type { ContentFileDescriptor, ManifestEntry } from '../model.js';
import { validateEntrySequenceOrder } from '../field-validation.js';
import { partitionTypes } from '../partition-layout.js';
import { legacyFileSequence, validateManifestContentFile } from '../model.js';
import { bytesPerMebibyteBigInt } from '../../units/bytes.js';

interface ManifestPartitionField {
  name: string;
  avroName: string;
  id: number;
  type: Primitive;
}

function manifestSchema(
  version: FormatVersion,
  fieldsInPartition: readonly ManifestPartitionField[],
): AvroSchema {
  const partition = record(
    'r102',
    fieldsInPartition.map((field) => ({
      ...avroField(
        field.avroName,
        field.id,
        avroType(field.type, field.id),
        false,
      ),
      ...(field.avroName !== field.name && {
        'iceberg-field-name': field.name,
      }),
    })),
  );
  const fields = [
    avroField('file_path', manifestField.filePath, 'string'),
    avroField('file_format', manifestField.fileFormat, 'string'),
    avroField('partition', manifestField.partition, partition),
    avroField('record_count', manifestField.recordCount, 'long'),
    avroField('file_size_in_bytes', manifestField.fileSize, 'long'),
    ...manifestMetricFields.map(([, name, id, key, value, type]) =>
      avroField(name, id, intMap(key, value, type), false),
    ),
    avroField('key_metadata', manifestField.keyMetadata, 'bytes', false),
    avroField(
      'split_offsets', manifestField.splitOffsets,
      list('long', manifestField.splitOffset), false,
    ),
    avroField('sort_order_id', manifestField.sortOrderId, 'int', false),
  ];
  if (version === 1) {
    fields.splice(5, 0, avroField('block_size_in_bytes', 105, 'long'));
  } else {
    fields.unshift(avroField('content', manifestField.content, 'int'));
    fields.push(
      avroField(
        'equality_ids', manifestField.equalityIds,
        list('int', manifestField.equalityId), false,
      ),
      avroField(
        'referenced_data_file', manifestField.referencedDataFile,
        'string', false,
      ),
    );
  }
  if (version === 3) {
    fields.push(
      avroField('first_row_id', manifestField.firstRowId, 'long', false),
      avroField('content_offset', manifestField.contentOffset, 'long', false),
      avroField(
        'content_size_in_bytes', manifestField.contentSize, 'long', false,
      ),
    );
  }
  const entry = [
    avroField('status', manifestField.status, 'int'),
    avroField('snapshot_id', manifestField.snapshotId, 'long', version === 1),
  ];
  if (version >= 2) {
    entry.push(
      avroField('sequence_number', manifestField.sequenceNumber, 'long', false),
      avroField(
        'file_sequence_number', manifestField.fileSequenceNumber, 'long', false,
      ),
    );
  }
  return record('manifest_entry', [
    ...entry,
    avroField('data_file', manifestField.dataFile, record('r2', fields)),
  ]);
}

export type ManifestWriter = ReturnType<typeof prepareAvroWriter>;
const manifestWriters = new Map<string, ManifestWriter>();

function manifestWriter(
  version: FormatVersion,
  fields: readonly ManifestPartitionField[],
): ManifestWriter {
  const key = JSON.stringify([version, fields]);
  const cached = manifestWriters.get(key);
  if (cached) {
    return cached;
  }
  const writer = prepareAvroWriter(manifestSchema(version, fields));
  if (key.length <= 4096) {
    if (manifestWriters.size === 32) {
      const first = manifestWriters.keys().next();
      manifestWriters.delete(requiredValue(
        first.value,
        "manifestWriter first.value value",
      ));
    }
    manifestWriters.set(key, writer);
  }
  return writer;
}

function encodePartition(type: Primitive, value: unknown): unknown {
  if (value == null) {
    return null;
  }
  if (type === 'uuid') {
    return uuidBytes(value);
  }
  const decimal = decimalParts(type);
  if (decimal) {
    return signedBytes(
      decimalValue(type, value),
      decimalByteWidth(decimal[0]),
    );
  }
  const canonical = primitiveValue(type, value);
  return canonical instanceof Uint8Array ? Buffer.from(canonical) : canonical;
}

function validateEntrySequences(
  entry: ManifestEntry, version: FormatVersion, manifestSequence?: bigint,
): void {
  const { dataSequenceNumber: data, fileSequenceNumber: sequence } = entry;
  if (entry.status !== EntryStatus.Added &&
      (data == null ||
        (sequence == null &&
          (version === 2 || entry[legacyFileSequence] === undefined)))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Existing or deleted entry for ${entry.file.path} requires data and ` +
        'file sequence numbers' + missingSequenceOrigin(entry),
    );
  }
  if ((data != null && data < 0n) || (sequence != null && sequence < 0n)) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Negative manifest sequence number for ${
        entry.file.path}`,
    );
  }
  const inherited = entry.status === EntryStatus.Added
    ? manifestSequence ?? null : null;
  validateEntrySequenceOrder(
    entry.file.path, data ?? inherited, sequence ?? inherited,
    manifestSequence, 'INVALID_ARGUMENT',
  );
}

function missingSequenceOrigin(entry: ManifestEntry): string {
  const origin = entry[legacyFileSequence];
  if (entry.fileSequenceNumber !== null || origin === undefined) {
    return '';
  }
  return origin === null
    ? '. The original addition snapshot is unknown'
    : `. Could not recover the file sequence from addition snapshot ${origin}`;
}

export interface ManifestWriteOptions {
  version: FormatVersion;
  schema: Schema;
  spec: PartitionSpec;
  content: ManifestContent;
  /** Sequence of the snapshot writing the manifest, if already assigned. */
  sequenceNumber?: bigint;
}

function validateNewV3Entry(
  entry: ManifestEntry, manifestSequence: bigint | undefined,
): void {
  if (
    entry.status !== EntryStatus.Added ||
    (manifestSequence !== undefined &&
      entry.fileSequenceNumber != null &&
      entry.fileSequenceNumber < manifestSequence)
  ) {
    return;
  }
  const file = entry.file;
  if (
    file.content === FileContent.PositionDeletes && file.format !== 'PUFFIN'
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `New position deletes require a deletion vector: ${file.path}`,
    );
  }
  if (file.content === FileContent.Data && file.firstRowId != null) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `New data files must inherit their first row ID: ${file.path}`,
    );
  }
}

export function encodeManifest(
  options: ManifestWriteOptions,
  entries: ManifestEntry[],
): Buffer {
  if (options.version <= 2) {
    validateSchemaVersion(options.schema, options.version);
  }
  const qualified = options.version === 2 ? entries.map((entry) => ({
    ...entry,
    file: {
      ...entry.file,
      path: qualifiedMetadataPath(entry.file.path),
      ...(entry.file.referencedDataFile != null && {
        referencedDataFile: qualifiedMetadataPath(
          entry.file.referencedDataFile,
        ),
      }),
    },
  })) : entries;
  return encodeManifestEntries(
    options,
    qualified,
    partitionTypes(options.schema, options.spec),
  );
}

function addAvroMetrics(
  dataFile: Record<string, unknown>,
  file: ContentFileDescriptor,
  uuidIds: readonly number[],
): void {
  const unsafe = uuidIds.filter((id) =>
    ambiguousUuidBounds(file.lowerBounds?.get(id), file.upperBounds?.get(id)),
  );
  for (const [key, name] of manifestMetricFields) {
    if (unsafe.length && (key === 'lowerBounds' || key === 'upperBounds')) {
      const bounds = new Map(file[key]);
      for (const id of unsafe) {
        bounds.delete(id);
      }
      dataFile[name] = bounds.size ? avroMetrics(bounds) : null;
    } else {
      dataFile[name] = avroMetrics(file[key]);
    }
  }
}

export function encodeManifestEntries(
  options: ManifestWriteOptions,
  entries: ManifestEntry[],
  types: ReadonlyMap<string, Primitive>,
  compression: AvroCompression = ['deflate'],
): Buffer {
  const { version, schema, spec, content, sequenceNumber: manifestSequence } =
    options;
  if (version === 1 && content !== ManifestContent.Data) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Iceberg v1 does not support delete manifests',
    );
  }
  const header: Record<string, string> = {
    schema: stringifyIcebergJson(wireSchema(schema, true)),
    'schema-id': String(schema['schema-id']),
    'partition-spec': stringifyIcebergJson(spec.fields),
    'partition-spec-id': String(spec['spec-id']),
    'format-version': String(version),
  };
  if (version >= 2) {
    header.content = content === ManifestContent.Data ? 'data' : 'deletes';
  }
  const uuidIds = version <= 3
    ? [...indexSchema(schema).values()].filter(({ type }) => type === 'uuid')
      .map(({ id }) => id)
    : [];
  const partitionFields = avroFieldNames(
    spec.fields,
    (field) => field['field-id'],
  ).map(({ field, name }) => {
    const type = types.get(field.name);
    if (type === undefined) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Missing manifest partition type for ${field.name}`,
      );
    }
    return { name: field.name, id: field['field-id'], avroName: name, type };
  });
  return manifestWriter(version, partitionFields)(
    entries,
    (entry) => {
      const file = entry.file;
      if (!isEntryStatus(entry.status)) {
        throw new IcebergError(
          'INVALID_ARGUMENT', `Invalid manifest entry status ${entry.status}`,
        );
      }
      if (manifestContentForFile(file.content) !== content) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Manifest mixes data and delete files',
        );
      }
      if (version >= 2) {
        validateEntrySequences(entry, version, manifestSequence);
      }
      validateManifestContentFile(file, version, 'INVALID_ARGUMENT');
      if (version === 3) {
        validateNewV3Entry(entry, manifestSequence);
      }
      if (
        version >= 3 && content === ManifestContent.Deletes &&
        file.firstRowId != null
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT', 'A delete file cannot have a first row ID',
        );
      }
      const dataFile: Record<string, unknown> = {
        content: file.content,
        file_path: file.path,
        file_format: file.format,
        partition: Object.fromEntries(
          partitionFields.map((field) => [
            field.avroName,
            encodePartition(field.type, file.partition[field.name]),
          ]),
        ),
        record_count: file.recordCount,
        file_size_in_bytes: file.fileSize,
        block_size_in_bytes: 64n * bytesPerMebibyteBigInt,
        sort_order_id: file.content === FileContent.PositionDeletes
          ? null
          : (file.sortOrderId ?? null),
        first_row_id: file.firstRowId ?? null,
        referenced_data_file: file.referencedDataFile ?? null,
        content_offset: file.contentOffset ?? null,
        content_size_in_bytes: file.contentSize ?? null,
        equality_ids: file.equalityIds ?? null,
        key_metadata: bytesForAvro(file.keyMetadata),
        split_offsets: file.splitOffsets ?? null,
      };
      addAvroMetrics(dataFile, file, uuidIds);
      return {
        status: entry.status,
        snapshot_id: entry.snapshotId,
        sequence_number: entry.dataSequenceNumber,
        file_sequence_number: entry.fileSequenceNumber,
        data_file: dataFile,
      };
    },
    header,
    compression[0],
    compression[1],
  );
}
