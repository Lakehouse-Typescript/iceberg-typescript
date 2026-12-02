import { catalogError } from '../errors.js';
import { asLong, validateSchema } from '../../metadata/index.js';
import { stringMap } from '../../metadata/values.js';
import type { ViewMetadata, ViewVersion } from '../view.js';
import {
  isSqlViewRepresentation,
  nextViewTimestamp,
  parseViewMetadataObject,
  viewId,
} from '../view.js';
import type { ViewRequirement, ViewUpdate } from './view.js';

interface ViewCommitState {
  lastAddedSchema?: number;
  lastAddedVersion?: number;
}

function conflict(message: string): never {
  throw catalogError('COMMIT_CONFLICT', message);
}

function checkRequirements(
  metadata: ViewMetadata,
  requirements: readonly ViewRequirement[],
): void {
  for (const requirement of requirements) {
    if (requirement.type !== 'assert-view-uuid') {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        `Unsupported view requirement ${requirement.type}`,
      );
    }
    if (
      requirement.uuid.toLowerCase() !== metadata['view-uuid'].toLowerCase()
    ) {
      throw catalogError(
        'COMMIT_BASE_REPLACED', 'View UUID changed during the commit',
      );
    }
  }
}

function activateVersion(
  metadata: ViewMetadata,
  versionId: number,
  addedVersionId: number | undefined,
): boolean {
  if (metadata['current-version-id'] === versionId) {
    return false;
  }
  const previous = metadata.versions.find(
    (version) => version['version-id'] === metadata['current-version-id'],
  );
  const next = metadata.versions.find(
    (version) => version['version-id'] === versionId,
  );
  if (!next) {
    conflict(`View version does not exist: ${versionId}`);
  }
  if (
    previous &&
    metadata.properties?.['replace.drop-dialect.allowed']?.toLowerCase() !==
      'true'
  ) {
    const nextDialects = new Set(
      next.representations
        .filter(isSqlViewRepresentation)
        .map((representation) => representation.dialect.toLowerCase()),
    );
    const missing = previous.representations
      .filter(isSqlViewRepresentation)
      .map((representation) => representation.dialect)
      .filter((dialect) => !nextDialects.has(dialect.toLowerCase()));
    if (missing.length) {
      throw catalogError(
        'INVALID_OPERATION',
        'Cannot replace view due to loss of SQL dialects: ' +
          [...new Set(missing)].join(', '),
      );
    }
  }
  metadata['current-version-id'] = versionId;
  metadata['version-log'] = [
    ...metadata['version-log'],
    {
      'timestamp-ms': addedVersionId === versionId
        ? next['timestamp-ms']
        : nextViewTimestamp(metadata),
      'version-id': versionId,
    },
  ];
  return true;
}

function addSchema(
  metadata: ViewMetadata,
  schema: Extract<ViewUpdate, { action: 'add-schema' }>['schema'],
  state: ViewCommitState,
): boolean {
  const value = structuredClone(schema);
  validateSchema(value);
  if (value.type !== 'struct') {
    throw catalogError('INVALID_ARGUMENT', 'View schema must be a struct');
  }
  const nextSchemaId = metadata.schemas.reduce(
    (max, item) => Math.max(max, item['schema-id']),
    -1,
  ) + 1;
  const schemaId = viewId(nextSchemaId, 'view schema ID');
  value['schema-id'] = schemaId;
  metadata.schemas.push(value);
  state.lastAddedSchema = schemaId;
  return true;
}

function updateProperties(
  metadata: ViewMetadata,
  update: Extract<ViewUpdate, { action: 'set-properties' }>,
): boolean {
  const properties = stringMap(update.updates, 'view property updates');
  const additions = Object.fromEntries(
    Object.entries(properties).filter(([key, value]) =>
      metadata.properties?.[key] !== value,
    ),
  );
  if (!Object.keys(additions).length) {
    return false;
  }
  metadata.properties = { ...metadata.properties, ...additions };
  return true;
}

function removeProperties(
  metadata: ViewMetadata,
  update: Extract<ViewUpdate, { action: 'remove-properties' }>,
): boolean {
  const properties = { ...metadata.properties };
  let changed = false;
  for (const property of update.removals) {
    if (Object.hasOwn(properties, property)) {
      delete properties[property];
      changed = true;
    }
  }
  if (changed) {
    metadata.properties = properties;
  }
  return changed;
}

function addVersion(
  metadata: ViewMetadata,
  update: Extract<ViewUpdate, { action: 'add-view-version' }>,
  state: ViewCommitState,
): boolean {
  const version: ViewVersion = structuredClone(update['view-version']);
  const versionId = viewId(version['version-id'], 'view version ID');
  const schemaId = version['schema-id'] === -1
    ? state.lastAddedSchema
    : viewId(version['schema-id'], 'view schema ID');
  if (schemaId === undefined) {
    conflict('Cannot set the last added schema: no schema was added');
  }
  version['schema-id'] = schemaId;
  if (metadata.versions.some((item) => item['version-id'] === versionId)) {
    conflict(`View version ID already exists: ${versionId}`);
  }
  if (!metadata.schemas.some((item) => item['schema-id'] === schemaId)) {
    conflict(`View schema ID does not exist: ${schemaId}`);
  }
  version['timestamp-ms'] = asLong(version['timestamp-ms'], 'view timestamp');
  metadata.versions.push(version);
  state.lastAddedVersion = versionId;
  return true;
}

function setCurrentVersion(
  metadata: ViewMetadata,
  update: Extract<ViewUpdate, { action: 'set-current-view-version' }>,
  state: ViewCommitState,
): boolean {
  const versionId = update['view-version-id'] === -1
    ? state.lastAddedVersion
    : viewId(update['view-version-id'], 'view version ID');
  if (versionId === undefined) {
    conflict('Cannot select the last added view version');
  }
  return activateVersion(metadata, versionId, state.lastAddedVersion);
}

function applyUpdate(
  metadata: ViewMetadata,
  update: ViewUpdate,
  state: ViewCommitState,
): boolean {
  switch (update.action) {
    case 'assign-uuid':
      if (update.uuid.toLowerCase() !== metadata['view-uuid'].toLowerCase()) {
        conflict('View UUID cannot be reassigned');
      }
      return false;
    case 'upgrade-format-version':
      if (update['format-version'] !== 1) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          `Unsupported view format version ${update['format-version']}`,
        );
      }
      return false;
    case 'add-schema':
      return addSchema(metadata, update.schema, state);
    case 'set-location':
      if (metadata.location === update.location) {
        return false;
      }
      metadata.location = update.location;
      return true;
    case 'set-properties':
      return updateProperties(metadata, update);
    case 'remove-properties':
      return removeProperties(metadata, update);
    case 'add-view-version':
      return addVersion(metadata, update, state);
    case 'set-current-view-version':
      return setCurrentVersion(metadata, update, state);
  }
}

export function applyViewCommit(
  base: ViewMetadata,
  requirements: readonly ViewRequirement[],
  updates: readonly ViewUpdate[],
): ViewMetadata {
  checkRequirements(base, requirements);
  const metadata = structuredClone(base);
  const state: ViewCommitState = {};
  let changed = false;
  for (const update of updates) {
    changed = applyUpdate(metadata, update, state) || changed;
  }
  return changed ? parseViewMetadataObject(metadata) : base;
}
