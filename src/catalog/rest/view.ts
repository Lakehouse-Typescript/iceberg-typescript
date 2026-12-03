import type { MetadataDocumentUpdate } from './commit-types.js';
import { stringMap } from '../../metadata/schema/values.js';
import { catalogError } from '../errors.js';
import { isDeepStrictEqual } from 'node:util';
import { array, string, validateViewSchema } from '../../metadata/index.js';
import type { Schema } from '../../metadata/index.js';
import type { RestLabels, RestTableCommitOptions } from './types.js';
import { schemaDefinition, wireSchema, wireSchemaDefinition }
  from '../../metadata/schema/wire-schema.js';
import { catalogCreationProperties } from './transport/paths.js';
import {
  nextViewTimestamp,
  viewId,
  viewRepresentations,
  viewVersion,
} from '../view.js';
import type { ViewDefinition, ViewMetadata, ViewVersion }
  from '../view.js';
import type { Namespace, TableIdentifier } from '../types.js';

export type RestViewDefinition = ViewDefinition;
export type RestViewCommitOptions = RestTableCommitOptions;

export interface RestViewResponse {
  metadata: ViewMetadata;
  metadataLocation: string;
  config: Record<string, string>;
  etag?: string;
  labels?: RestLabels;
}

export type ViewRequirement = { type: 'assert-view-uuid'; uuid: string };

export type ViewUpdate =
  | MetadataDocumentUpdate<1, readonly string[]>
  | { action: 'add-view-version'; 'view-version': ViewVersion }
  | { action: 'set-current-view-version'; 'view-version-id': number };

export interface ViewCommit {
  identifier: TableIdentifier;
  requirements?: readonly ViewRequirement[];
  updates: readonly ViewUpdate[];
}

function definitionSchema(schema: Schema): Schema {
  try {
    validateViewSchema(schema);
  } catch (error) {
    if (schema.type !== 'struct') {
      throw catalogError(
        'INVALID_ARGUMENT', 'View schema must be a struct',
      );
    }
    viewId(schema['schema-id'], 'view schema ID');
    throw error;
  }
  return wireSchema(schema);
}

function newVersion(
  options: RestViewDefinition,
  id: number,
  schemaId: number,
  namespace: Namespace,
  metadata?: ViewMetadata,
): ViewVersion {
  const current = metadata && viewVersion(metadata);
  const defaultNamespace = array(
    options.defaultNamespace ?? current?.['default-namespace'] ?? namespace,
    'default namespace',
  ).map((part) => {
    const value = string(part, 'namespace component');
    if (!value.trim()) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Empty default namespace component',
      );
    }
    return value;
  });
  const defaultCatalog =
    options.defaultCatalog === undefined
      ? current?.['default-catalog']
      : options.defaultCatalog;
  if (
    defaultCatalog !== undefined &&
    defaultCatalog !== null &&
    !string(defaultCatalog, 'default catalog').trim()
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Empty default catalog');
  }
  return {
    'version-id': id,
    'schema-id': schemaId,
    'timestamp-ms': nextViewTimestamp(metadata),
    representations: viewRepresentations(options.representations, true),
    summary: stringMap(
      options.summary ?? current?.summary ?? {},
      'view summary',
    ),
    'default-namespace': defaultNamespace,
    ...(defaultCatalog != null && { 'default-catalog': defaultCatalog }),
  };
}

function viewLocation(options: RestViewDefinition): string | undefined {
  if (
    options.location !== undefined &&
    !string(options.location, 'view location').trim()
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Empty view location');
  }
  return options.location;
}

type ConfiguredViewDefinition = ViewDefinition & {
  properties: Record<string, string>;
};

export function configureViewDefinition(
  options: RestViewDefinition,
  config: Readonly<Record<string, string>>,
): ConfiguredViewDefinition {
  return {
    ...options,
    properties: catalogCreationProperties(
      config, 'view', stringMap(options.properties ?? {}, 'view properties'),
    ),
  };
}

export function prepareViewCreation(
  namespace: Namespace,
  options: ViewDefinition,
  properties?: Record<string, string>,
) {
  const schema = definitionSchema(options.schema);
  return {
    schema,
    location: viewLocation(options),
    version: newVersion(options, 1, schema['schema-id'], namespace),
    properties:
      properties ?? stringMap(options.properties ?? {}, 'view properties'),
  };
}

export function createViewRequest(
  id: TableIdentifier,
  options: ConfiguredViewDefinition,
): unknown {
  const { version, ...definition } = prepareViewCreation(
    id.namespace, options, options.properties,
  );
  return { name: id.name, ...definition, 'view-version': version };
}

export function wireViewCommit(change: ViewCommit): ViewCommit {
  return {
    ...change,
    updates: change.updates.map((update) =>
      update.action === 'add-schema'
        ? { ...update, schema: definitionSchema(update.schema) }
        : update,
    ),
  };
}

function sameVersion(left: ViewVersion, right: ViewVersion): boolean {
  return (
    left['default-catalog'] === right['default-catalog'] &&
    isDeepStrictEqual(left['default-namespace'], right['default-namespace']) &&
    isDeepStrictEqual(left.summary, right.summary) &&
    isDeepStrictEqual(left.representations, right.representations)
  );
}

export function prepareViewReplacement(
  namespace: Namespace,
  metadata: ViewMetadata,
  options: ViewDefinition,
  configuredProperties?: Record<string, string>,
) {
  const schema = definitionSchema(options.schema);
  const definition = wireSchemaDefinition(schema);
  const existingSchema = metadata.schemas.find((item) =>
    isDeepStrictEqual(schemaDefinition(item), definition),
  );
  const candidate = newVersion(
    options,
    0,
    existingSchema?.['schema-id'] ?? -1,
    namespace,
    metadata,
  );
  const existing = metadata.versions.find(
    (item) =>
      item['schema-id'] === candidate['schema-id'] &&
      sameVersion(item, candidate),
  );
  if (!existing) {
    const next =
      metadata.versions.reduce(
        (max, item) => Math.max(max, item['version-id']),
        0,
      ) + 1;
    candidate['version-id'] = viewId(next, 'view version ID');
  }
  const properties = configuredProperties ??
    stringMap(options.properties ?? {}, 'view properties');
  const changed = Object.fromEntries(
    Object.entries(properties).filter(
      ([key, value]) =>
        !Object.hasOwn(metadata.properties ?? {}, key) ||
        metadata.properties?.[key] !== value,
    ),
  );
  const location = viewLocation(options);
  return {
    schema,
    definition,
    existingSchema,
    candidate,
    existing,
    properties,
    changed,
    location,
  };
}

export function planViewReplacement(
  id: TableIdentifier,
  metadata: ViewMetadata,
  options: ConfiguredViewDefinition,
): {
  updates: ViewUpdate[];
  matches: (metadata: ViewMetadata) => boolean;
} {
  const {
    schema,
    definition,
    existingSchema,
    candidate,
    existing,
    properties,
    changed,
    location,
  } = prepareViewReplacement(
    id.namespace, metadata, options, options.properties,
  );
  const updates: ViewUpdate[] = [];
  if (Object.keys(changed).length) {
    updates.push({ action: 'set-properties', updates: changed });
  }
  if (location !== undefined && location !== metadata.location) {
    updates.push({ action: 'set-location', location });
  }
  if (existing) {
    if (existing['version-id'] !== metadata['current-version-id']) {
      updates.push({
        action: 'set-current-view-version',
        'view-version-id': existing['version-id'],
      });
    }
  } else {
    if (!existingSchema) {
      updates.push({ action: 'add-schema', schema });
    }
    updates.push(
      { action: 'add-view-version', 'view-version': candidate },
      { action: 'set-current-view-version', 'view-version-id': -1 },
    );
  }
  return {
    updates,
    matches(result) {
      const current = viewVersion(result);
      const actual = result.schemas.find(
        (item) => item['schema-id'] === current['schema-id'],
      );
      return (
        actual !== undefined &&
        isDeepStrictEqual(schemaDefinition(actual), definition) &&
        sameVersion(current, candidate) &&
        (location === undefined || result.location === location) &&
        Object.entries(properties).every(
          ([key, value]) =>
            Object.hasOwn(result.properties ?? {}, key) &&
            result.properties?.[key] === value,
        )
      );
    },
  };
}
