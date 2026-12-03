import {
  versionAtOrBefore, type SqlRepresentation, type VersionSelection,
} from './sql/catalog/definition.js';
import { INT_MAX, stringMap } from '../metadata/schema/values.js';
import { catalogError } from './errors.js';
import {
  array,
  asLong,
  integer,
  object,
  metadataVersionErrorCode,
  parseMetadataJson,
  withMetadataErrors,
  string,
  validateViewSchema,
} from '../metadata/index.js';
import type { Schema } from '../metadata/index.js';

export interface SqlViewRepresentation extends SqlRepresentation {}

export interface ViewDefinition {
  schema: Schema;
  representations: readonly SqlViewRepresentation[];
  defaultNamespace?: readonly string[];
  defaultCatalog?: string | null;
  summary?: Record<string, string>;
  properties?: Record<string, string>;
  location?: string;
}

export type ViewRepresentation =
  SqlViewRepresentation | (Record<string, unknown> & { type: string });

export interface ViewVersion {
  'version-id': number;
  'schema-id': number;
  'timestamp-ms': bigint;
  summary: Record<string, string>;
  representations: ViewRepresentation[];
  'default-catalog'?: string;
  'default-namespace': string[];
}

export interface ViewHistoryEntry {
  'timestamp-ms': bigint;
  'version-id': number;
}

export interface ViewMetadata {
  'view-uuid': string;
  'format-version': 1;
  location: string;
  schemas: Schema[];
  'current-version-id': number;
  versions: ViewVersion[];
  'version-log': ViewHistoryEntry[];
  properties?: Record<string, string>;
}

export interface ViewVersionSelection extends VersionSelection {}

export function nextViewTimestamp(metadata?: ViewMetadata): bigint {
  return (metadata?.['version-log'] ?? []).reduce(
    (latest, entry) =>
      latest < entry['timestamp-ms'] ? entry['timestamp-ms'] : latest,
    BigInt(Date.now()),
  );
}

export function viewId(value: unknown, label: string): number {
  const id = integer(value, label);
  if (id < 0 || id > INT_MAX) {
    throw catalogError('INVALID_ARGUMENT', `Invalid ${label} ${id}`);
  }
  return id;
}

function requiredText(value: unknown, label: string): string {
  const text = string(value, label);
  if (!text.trim()) {
    throw catalogError('INVALID_ARGUMENT', `Missing ${label}`);
  }
  return text;
}

export function isSqlViewRepresentation(
  representation: ViewRepresentation,
): representation is SqlViewRepresentation {
  return representation.type === 'sql';
}

export function viewRepresentations(
  value: unknown,
  writing = false,
): ViewRepresentation[] {
  const dialects = new Set<string>();
  const representations = array(
    value,
    'view representations',
  ).map<ViewRepresentation>((raw) => {
    const row = object(raw, 'view representation');
    const type = requiredText(row.type, 'view representation type');
    if (type.toLowerCase() !== 'sql') {
      if (writing) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          `Unsupported view representation ${type}`,
        );
      }
      return { ...row, type };
    }
    const dialect = requiredText(row.dialect, 'view SQL dialect');
    const key = dialect.toLowerCase();
    if (dialects.has(key)) {
      throw catalogError(
        'INVALID_METADATA',
        `Duplicate view SQL dialect ${dialect}`,
      );
    }
    dialects.add(key);
    return { type: 'sql', dialect, sql: requiredText(row.sql, 'view SQL') };
  });
  if (!representations.length) {
    throw catalogError(
      'INVALID_METADATA',
      'A view version requires at least one representation',
    );
  }
  return representations;
}

export function parseViewVersion(
  value: unknown,
  options: { allowLastAddedSchemaId?: boolean } = {},
): ViewVersion {
  const raw = object(value, 'view version');
  const schemaId = raw['schema-id'];
  return {
    'version-id': viewId(raw['version-id'], 'view version ID'),
    'schema-id': options.allowLastAddedSchemaId && schemaId === -1
      ? -1
      : viewId(schemaId, 'view schema ID'),
    'timestamp-ms': asLong(raw['timestamp-ms'], 'view timestamp'),
    summary: stringMap(raw.summary, 'view summary'),
    representations: viewRepresentations(raw.representations),
    ...(raw['default-catalog'] != null && {
      'default-catalog': requiredText(
        raw['default-catalog'],
        'default catalog',
      ),
    }),
    'default-namespace': array(
      raw['default-namespace'],
      'default namespace',
    ).map((part) => requiredText(part, 'namespace component')),
  };
}

export function parseViewMetadataObject(value: unknown): ViewMetadata {
  return withMetadataErrors(() => readViewMetadata(value));
}

function readViewMetadata(value: unknown): ViewMetadata {
  const raw = object(value, 'view metadata');
  if (raw['format-version'] !== 1) {
    throw catalogError(
      metadataVersionErrorCode(raw['format-version']),
      `Unsupported Iceberg view version ${raw['format-version']}`,
    );
  }
  const uuid = requiredText(raw['view-uuid'], 'view UUID');
  if (!/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(uuid)) {
    throw catalogError('INVALID_METADATA', 'Invalid view UUID');
  }
  const schemaIds = new Set<number>();
  const schemas = array(raw.schemas, 'view schemas').map((item) => {
    const rawSchema = object(item, 'view schema');
    const schema =
      rawSchema['schema-id'] === undefined
        ? { ...rawSchema, 'schema-id': 0 }
        : rawSchema;
    const id = viewId(schema['schema-id'], 'view schema ID');
    if (schema.type !== 'struct' || schemaIds.has(id)) {
      throw catalogError(
        'INVALID_METADATA',
        `Invalid or duplicate view schema ID ${id}`,
      );
    }
    validateViewSchema(schema);
    schemaIds.add(id);
    return schema;
  });
  const ids = new Set<number>();
  const versions = array(raw.versions, 'view versions').map((item) => {
    const version = parseViewVersion(item);
    const id = version['version-id'];
    if (ids.has(id)) {
      throw catalogError(
        'INVALID_METADATA',
        `Duplicate view version ID ${id}`,
      );
    }
    if (!schemaIds.has(version['schema-id'])) {
      throw catalogError(
        'INVALID_METADATA',
        `Missing schema for view version ${id}`,
      );
    }
    ids.add(id);
    return version;
  });
  const current = viewId(raw['current-version-id'], 'current view version ID');
  if (!ids.has(current)) {
    throw catalogError(
      'INVALID_METADATA',
      `Missing current view version ${current}`,
    );
  }
  const history = array(raw['version-log'], 'view version log').map((item) => {
    const entry = object(item, 'view history entry');
    const id = viewId(entry['version-id'], 'history view version ID');
    return {
      'timestamp-ms': asLong(entry['timestamp-ms'], 'view history timestamp'),
      'version-id': id,
    };
  });
  return {
    'view-uuid': uuid,
    'format-version': 1,
    location: requiredText(raw.location, 'view location'),
    schemas,
    'current-version-id': current,
    versions,
    'version-log': history,
    ...(raw.properties !== undefined && {
      properties: stringMap(raw.properties, 'view properties'),
    }),
  };
}

export function parseViewMetadata(source: string | Uint8Array): ViewMetadata {
  return parseViewMetadataObject(parseMetadataJson(source));
}

export function viewVersion(
  metadata: ViewMetadata,
  selection: ViewVersionSelection = {},
): ViewVersion {
  let id = selection.versionId ?? metadata['current-version-id'];
  if (selection.asOf !== undefined) {
    if (selection.versionId !== undefined) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Choose either a view version ID or a timestamp',
      );
    }
    const timestamp = asLong(
      selection.asOf instanceof Date
        ? selection.asOf.getTime()
        : selection.asOf,
      'view timestamp',
    );
    const entry = versionAtOrBefore(metadata['version-log'], timestamp);
    if (!entry) {
      throw catalogError(
        'INVALID_OPERATION',
        `No retained view version at or before ${timestamp}`,
      );
    }
    id = entry['version-id'];
  }
  const version = metadata.versions.find(
    (candidate) => candidate['version-id'] === id,
  );
  if (!version) {
    if (selection.asOf !== undefined) {
      throw catalogError(
        'INVALID_OPERATION',
        `View version ${id} selected by timestamp is no longer retained`,
      );
    }
    throw catalogError('INVALID_ARGUMENT', `Unknown view version ${id}`);
  }
  return version;
}

export function viewSql(
  metadata: ViewMetadata,
  dialect: string,
  selection?: ViewVersionSelection,
): SqlViewRepresentation {
  const version = viewVersion(metadata, selection);
  const key = dialect.toLowerCase();
  const representation = version.representations.find(
    (item) =>
      isSqlViewRepresentation(item) && item.dialect.toLowerCase() === key,
  );
  if (!representation || !isSqlViewRepresentation(representation)) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      `View version ${version['version-id']} has no ${dialect} SQL`,
    );
  }
  return representation;
}
