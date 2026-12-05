import {
  isFormatVersion,
  array,
  asLong,
  checkOptionalIntegers,
  checkOptionalProperties,
  checkOptionalStrings,
  integer,
  isUuid,
  metadataArray,
  metadataId,
  metadataTimestamp,
  normalizeLong,
  object,
  optionalMetadataValue,
  string,
} from './schema/values.js';
import { validateTableConstraints } from './schema/constraints.js';
import {
  IcebergError, invalidMetadata, withIcebergErrorCode,
} from '../errors.js';
import { validateSchemaVersion } from './schema/field-values.js';
import { gunzipMetadata } from './gzip.js';
import {
  externalTableLocation, hasLocationScheme, legacyAbsoluteMetadataPath,
  legacyPathPrefix,
  resolveMetadataPath,
} from './location.js';
import { validateStatsOnlyFields } from './metrics/fields.js';
import { isStoredValueExpression } from '../expressions/stored-expression.js';
import { parseIcebergJson, stringifyIcebergJson } from './json.js';
import {
  checkPartitionSpecs, checkSortOrders, singleTransformSource, specsFor,
} from './partitioning/layout.js';
import { indexedSchema, indexSchema, schemaFor } from './schema/schema.js';
import { fieldPath } from './schema/fields.js';
import { isKnownTransform, transformType } from '../values/partition.js';
import {
  checkRefs,
  checkSnapshotLog,
  checkSnapshots,
} from './snapshot/index.js';
import {
  checkStatisticsFiles, isStatisticsPath, tableStatisticsEntries,
} from './metrics/statistics.js';
import type {
  DeepReadonly,
  Field,
  FormatVersion,
  Schema,
  TableMetadata,
  ValidatedTableMetadata,
} from './types.js';

function decodeMetadataJson(source: string | Uint8Array): unknown {
  if (typeof source === 'string') {
    return parseIcebergJson(source);
  }
  const bytes = gunzipMetadata(source) ?? source;
  const buffer =
    bytes.buffer instanceof ArrayBuffer
      ? Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
      : Buffer.from(bytes);
  return parseIcebergJson(buffer.toString('utf8'));
}

export function parseMetadataJson(source: string | Uint8Array): unknown {
  try {
    return decodeMetadataJson(source);
  } catch (error) {
    if (
      error instanceof SyntaxError ||
      (error instanceof Error && 'code' in error &&
        typeof error.code === 'string' && error.code.startsWith('Z_'))
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Malformed table metadata',
        { cause: error },
      );
    }
    throw error;
  }
}

/**
 * Parses table metadata from JSON or gzip-compressed JSON and validates it.
 * Long values are converted to
 * `bigint` in place. Checks run in a fixed order, so the first problem found is
 * the one reported.
 */
export interface ParseMetadataOptions {
  /**
   * Base location supplied by the catalog when v4 metadata omits its location.
   */
  tableLocation?: string;
  /** Reject metadata for a different table UUID. */
  expectedUuid?: string;
  strictSchemaVersion?: boolean;
}

export function parseMetadata(
  source: string | Uint8Array,
  options?: ParseMetadataOptions,
): ValidatedTableMetadata {
  return parseMetadataObject(parseMetadataJson(source), options);
}

export function serializeTableMetadata(
  metadata: DeepReadonly<Omit<TableMetadata, 'location'>> & {
    readonly location?: string;
  },
  indent?: number,
  options?: ParseMetadataOptions,
): { contents: string; state: TableMetadata } {
  const contents = stringifyIcebergJson(metadata, indent);
  return {
    contents,
    state: parseMetadataObject(parseIcebergJson(contents), options),
  };
}

/**
 * Validates an owned metadata JSON object and normalizes its long values in
 * place.
 */
export function parseMetadataObject(
  source: unknown,
  options: ParseMetadataOptions = {},
): ValidatedTableMetadata {
  return withMetadataErrors(() => {
    const table = object(source, 'table metadata');
    const external = table.location === undefined;
    const schemaIndexes = table.constraints !== undefined ||
      table['stats-fields'] !== undefined
      ? new Map<Schema, ReadonlyMap<number, Field>>()
      : undefined;
    validateTableMetadata(table, options, schemaIndexes);
    if (table['format-version'] === 1) {
      checkCurrentV1PartitionSources(table);
    }
    if (external) {
      table[externalTableLocation] = table.location;
    }
    assertTableUuid(table, options.expectedUuid);
    const index = schemaIndexes
      ? (schema: Schema) => schemaIndexes.get(schema) ?? indexSchema(schema)
      : undefined;
    validateTableConstraints(table, undefined, index);
    validateStatsOnlyFields(table, index);
    if (table['format-version'] === 4) {
      resolveV4MetadataPaths(table);
    }
    return table;
  });
}

export function withMetadataErrors<T>(validate: () => T): T {
  try {
    return validate();
  } catch (error) {
    if (
      error instanceof IcebergError &&
      error.icebergCode === 'INVALID_ARGUMENT'
    ) {
      throw withIcebergErrorCode(error, 'INVALID_METADATA');
    }
    throw error;
  }
}

export function metadataVersionErrorCode(version: unknown):
  'INVALID_METADATA' | 'UNSUPPORTED_FEATURE' {
  return typeof version === 'number' && Number.isSafeInteger(version) &&
    version > 0 ? 'UNSUPPORTED_FEATURE' : 'INVALID_METADATA';
}

export function assertTableUuid(
  table: TableMetadata,
  expectedUuid: string | undefined,
): void {
  if (
    expectedUuid !== undefined &&
    table['table-uuid']?.toLowerCase() !== expectedUuid.toLowerCase()
  ) {
    throw new IcebergError(
      'COMMIT_BASE_REPLACED',
      'Table UUID changed while refreshing metadata',
    );
  }
}

function validateTableMetadata(
  table: Record<string, unknown>,
  options: ParseMetadataOptions,
  schemaIndexes: Map<Schema, ReadonlyMap<number, Field>> | undefined,
): asserts table is ValidatedTableMetadata & Record<string, unknown> {
  const version = table['format-version'];
  if (!isFormatVersion(version)) {
    throw new IcebergError(
      metadataVersionErrorCode(version),
      `Unsupported Iceberg format version ${version}`,
    );
  }
  if (version === 4) {
    if (table.location === undefined && options.tableLocation !== undefined) {
      table.location = legacyAbsoluteMetadataPath(options.tableLocation);
    }
    if (
      typeof table.location !== 'string' ||
      !hasLocationScheme(table.location)
    ) {
      invalidMetadata(
        'Iceberg v4 requires an absolute table location in metadata or ' +
          'from the catalog',
      );
    }
  }
  checkTableFields(table, version);
  const snapshotIds = checkSnapshots(table, version);
  checkSnapshotLog(table);
  checkStatisticsFiles(table);
  checkRefs(table, snapshotIds);
  checkSchemas(table, version, schemaIndexes, options.strictSchemaVersion);
  checkPartitionSpecs(table, version);
  checkSortOrders(table, version);
  checkMetadataHistory(table);
  checkEncryptionKeys(table);
}

function resolveV4MetadataPaths(table: TableMetadata): void {
  const resolve = (path: string) => resolveMetadataPath(table.location, path);
  const prefix = legacyPathPrefix(table.location);
  const qualify = (path: string) => legacyAbsoluteMetadataPath(path, prefix);
  for (const snapshot of table.snapshots ?? []) {
    if (snapshot['root-manifest'] !== undefined) {
      snapshot['root-manifest'] = resolve(snapshot['root-manifest']);
    }
    if (snapshot['manifest-list'] !== undefined) {
      snapshot['manifest-list'] = resolve(
        qualify(snapshot['manifest-list']),
      );
    }
    if (snapshot.manifests !== undefined) {
      snapshot.manifests = snapshot.manifests.map(qualify);
    }
  }
  for (const entry of table['metadata-log'] ?? []) {
    entry['metadata-file'] = resolve(entry['metadata-file']);
  }
  for (const entry of tableStatisticsEntries(table)) {
    if (isStatisticsPath(entry)) {
      entry['statistics-path'] = resolve(entry['statistics-path']);
    }
  }
  for (const entry of table['partition-statistics'] ?? []) {
    entry['statistics-path'] = resolve(entry['statistics-path']);
  }
}

function checkCurrentV1PartitionSources(table: TableMetadata): void {
  const id = table['default-spec-id'] ?? 0;
  const spec = specsFor(table).find((candidate) => candidate['spec-id'] === id);
  if (!spec) {
    invalidMetadata('Missing default partition spec');
  }
  const schema = schemaFor(table);
  for (const field of spec.fields) {
    if (field.transform === 'void') {
      continue;
    }
    const sourceId = singleTransformSource(field);
    const source = fieldPath(schema.fields, sourceId)?.at(-1);
    if (typeof source?.type !== 'string') {
      invalidMetadata(
        `Invalid partition source ID ${sourceId} for field ${field.name}`,
      );
    }
    if (isKnownTransform(field.transform)) {
      try {
        transformType(field.transform, source.type);
      } catch (error) {
        throw error instanceof IcebergError
          ? withIcebergErrorCode(error, 'INVALID_METADATA')
          : error;
      }
    }
  }
}

function checkTableFields(
  table: Record<string, unknown>,
  version: FormatVersion,
): void {
  string(table.location, 'location');
  table['last-updated-ms'] = metadataTimestamp(
    table['last-updated-ms'], 'last-updated-ms',
  );
  metadataId(table['last-column-id'], 'last-column-id');
  const nextRowId = normalizeLong(table, 'next-row-id');
  const current = table['current-snapshot-id'];
  if (current != null) {
    table['current-snapshot-id'] = asLong(current, 'current-snapshot-id');
  }
  const identifiers = [
    'current-schema-id',
    'default-spec-id',
    'last-partition-id',
    'default-sort-order-id',
  ];
  if (version >= 2) {
    const sequence = normalizeLong(table, 'last-sequence-number');
    if (!isUuid(string(table['table-uuid'], 'table-uuid'))) {
      invalidMetadata('Invalid table-uuid');
    }
    checkNonnegativeLong(sequence, 'last-sequence-number');
    array(table.schemas, 'schemas');
    array(table['partition-specs'], 'partition-specs');
    array(table['sort-orders'], 'sort-orders');
    for (const key of identifiers) {
      metadataId(table[key], key);
    }
  } else {
    delete table['last-sequence-number'];
    checkOptionalStrings(table, ['table-uuid']);
    checkOptionalIntegers(table, identifiers);
  }
  if (version >= 3) {
    checkNonnegativeLong(nextRowId, 'next-row-id');
  }
  checkOptionalProperties(table, 'properties');
}

function checkNonnegativeLong(value: bigint | undefined, key: string): void {
  if ((value ?? asLong(value, key)) < 0n) {
    invalidMetadata(`Invalid negative ${key}`);
  }
}

function checkSchemas(
  table: Record<string, unknown>,
  version: FormatVersion,
  schemaIndexes: Map<Schema, ReadonlyMap<number, Field>> | undefined,
  strictVersion = false,
): void {
  const current = optionalMetadataValue(table, 'current-schema-id');
  const lastColumnId = integer(table['last-column-id'], 'last-column-id');
  const checkVersionedSchema = (input: unknown): Schema => {
    const raw = object(input, 'schema');
    if (version === 4) {
      delete raw['identifier-field-ids'];
    }
    const { schema, fields } = indexedSchema(raw, false, lastColumnId);
    if (version >= 3 || strictVersion) {
      validateSchemaVersion(schema, version, fields.values());
    } else {
      for (const field of fields.values()) {
        if (field.type === 'file') {
          invalidMetadata('The file type requires Iceberg format version 4');
        }
        if (
          isStoredValueExpression(field['initial-default']) ||
          isStoredValueExpression(field['write-default'])
        ) {
          invalidMetadata(
            'Default expressions require Iceberg format version 4',
          );
        }
      }
    }
    schemaIndexes?.set(schema, fields);
    return schema;
  };
  const legacy = optionalMetadataValue(table, 'schema');
  let legacyId: number | undefined;
  if (legacy !== undefined) {
    const schema = object(legacy, 'legacy schema');
    if (schema['schema-id'] === undefined) {
      schema['schema-id'] = 0;
    }
    legacyId = checkVersionedSchema(schema)['schema-id'];
  }
  const schemaIds = new Set<number>();
  const schemas = optionalMetadataValue(table, 'schemas');
  for (const schema of schemas === undefined ? [] : array(schemas, 'schemas')) {
    const id = checkVersionedSchema(schema)['schema-id'];
    if (schemaIds.has(id)) {
      invalidMetadata(`Duplicate schema ID ${id}`);
    }
    schemaIds.add(id);
  }
  if (typeof current === 'number' && schemaIds.has(current)) {
    return;
  }
  if (version === 1) {
    if (schemas === undefined && legacyId !== undefined &&
      (current === undefined || current === legacyId)) {
      return;
    }
    if (current === undefined) {
      const selected = legacyId ?? (schemaIds.size === 1
        ? schemaIds.values().next().value : undefined);
      if (selected !== undefined && schemaIds.has(selected)) {
        table['current-schema-id'] = selected;
        return;
      }
    }
  }
  invalidMetadata(`Missing schema ${current}`);
}

function checkMetadataHistory(table: Record<string, unknown>): void {
  for (const item of metadataArray(table, 'metadata-log')) {
    const entry = object(item, 'metadata log entry');
    entry['timestamp-ms'] = metadataTimestamp(
      entry['timestamp-ms'], 'metadata log timestamp-ms',
    );
    string(entry['metadata-file'], 'metadata log file');
  }
}

function checkEncryptionKeys(table: Record<string, unknown>): void {
  for (const item of metadataArray(table, 'encryption-keys')) {
    const key = object(item, 'encryption key');
    string(key['key-id'], 'encryption key ID');
    string(key['encrypted-key-metadata'], 'encrypted key metadata');
    checkOptionalStrings(key, ['encrypted-by-id']);
    checkOptionalProperties(key, 'properties');
  }
}
