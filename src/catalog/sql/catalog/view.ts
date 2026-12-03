import { catalogError } from '../../errors.js';
import { randomUUID } from 'node:crypto';
import {
  prepareViewCreation,
  prepareViewReplacement,
} from '../../rest/view.js';
import type { Namespace } from '../../types.js';
import {
  isSqlViewRepresentation,
  nextViewTimestamp,
  viewId,
  viewVersion,
} from '../../view.js';
import type { ViewDefinition, ViewMetadata, ViewVersion } from '../../view.js';

export function retainMetastoreViewVersions(
  metadata: ViewMetadata,
): ViewMetadata {
  const property = metadata.properties?.['version.history.num-entries'] ?? '10';
  const limit = Number(property);
  if (!/^\+?\d+$/.test(property) || limit < 1 || limit > 0x7fffffff) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'version.history.num-entries must be a positive integer',
    );
  }
  if (metadata.versions.length <= limit) {
    return metadata;
  }

  const current = viewVersion(metadata);
  const remaining = metadata.versions
    .filter((item) => item !== current)
    .toSorted((a, b) => b['version-id'] - a['version-id']);
  const versions = [current, ...remaining.slice(0, limit - 1)];
  const retained = new Set(versions.map((version) => version['version-id']));
  const log = metadata['version-log'];
  return {
    ...metadata,
    versions,
    'version-log': log.slice(
      log.findLastIndex((entry) => !retained.has(entry['version-id'])) + 1,
    ),
  };
}

function sqlDialects(version: ViewVersion): Set<string> {
  return new Set(
    version.representations
      .filter(isSqlViewRepresentation)
      .map((item) => item.dialect.toLowerCase()),
  );
}

function activateVersion(
  metadata: ViewMetadata,
  version: ViewVersion,
  timestamp: bigint,
): ViewMetadata {
  const id = version['version-id'];
  if (metadata['current-version-id'] === id) {
    return retainMetastoreViewVersions(metadata);
  }
  if (
    metadata.properties?.['replace.drop-dialect.allowed']?.toLowerCase() !==
    'true'
  ) {
    const updated = sqlDialects(version);
    const missing = [...sqlDialects(viewVersion(metadata))].filter(
      (dialect) => !updated.has(dialect),
    );
    if (missing.length) {
      throw catalogError(
        'INVALID_OPERATION',
        'Cannot replace view due to loss of SQL dialects: ' +
          missing.join(', '),
      );
    }
  }
  return retainMetastoreViewVersions({
    ...metadata,
    'current-version-id': id,
    'version-log': [
      ...metadata['version-log'],
      { 'timestamp-ms': timestamp, 'version-id': id },
    ],
  });
}

export function createMetastoreViewMetadata(
  namespace: Namespace,
  options: ViewDefinition,
  defaultLocation: string,
): ViewMetadata {
  const plan = prepareViewCreation(namespace, options);
  const schema = { ...plan.schema, 'schema-id': 0 };
  const version = { ...plan.version, 'schema-id': 0 };
  return retainMetastoreViewVersions({
    'view-uuid': randomUUID(),
    'format-version': 1,
    location: plan.location ?? defaultLocation,
    schemas: [schema],
    versions: [version],
    'current-version-id': 1,
    'version-log': [
      { 'timestamp-ms': version['timestamp-ms'], 'version-id': 1 },
    ],
    properties: plan.properties,
  });
}

export function replaceMetastoreViewMetadata(
  namespace: Namespace,
  metadata: ViewMetadata,
  options: ViewDefinition,
): ViewMetadata {
  const plan = prepareViewReplacement(namespace, metadata, options);
  const location = plan.location ?? metadata.location;
  if (
    plan.existing?.['version-id'] === metadata['current-version-id'] &&
    location === metadata.location &&
    Object.keys(plan.changed).length === 0
  ) {
    return metadata;
  }

  const next = {
    ...metadata,
    location,
    properties: { ...metadata.properties, ...plan.changed },
  };
  if (plan.existing) {
    return activateVersion(next, plan.existing, plan.candidate['timestamp-ms']);
  }

  let schemaId = plan.existingSchema?.['schema-id'];
  if (schemaId === undefined) {
    const highest = metadata.schemas.reduce(
      (max, item) => Math.max(max, item['schema-id']),
      -1,
    );
    schemaId = viewId(highest + 1, 'view schema ID');
    next.schemas = [
      ...metadata.schemas,
      { ...plan.schema, 'schema-id': schemaId },
    ];
  }
  const version = { ...plan.candidate, 'schema-id': schemaId };
  next.versions = [...metadata.versions, version];
  return activateVersion(next, version, version['timestamp-ms']);
}

export function rollbackMetastoreViewMetadata(
  metadata: ViewMetadata,
  versionId: number,
): ViewMetadata {
  const version = viewVersion(metadata, { versionId });
  return metadata['current-version-id'] === versionId
    ? metadata
    : activateVersion(metadata, version, nextViewTimestamp(metadata));
}
