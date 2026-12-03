import { catalogError } from '../errors.js';
import {
  indexSchema,
  parseMetadata,
  schemaFor,
  specsFor,
  stringifyIcebergJson,
} from '../../metadata/index.js';
import type {
  DeepReadonly,
  TableMetadata,
} from '../../metadata/index.js';
import {
  isArray,
  isRecord,
  isUpgradeFormatVersion,
  nextMetadataTimestamp,
} from '../../metadata/schema/values.js';
import { initialLastAssignedPartitionFieldId }
  from '../../partition/field-ids.js';
import {
  upgradeTableMetadata,
  validateSchemaChange,
} from '../../table-evolution/index.js';
import type { CommitRequirement, TableUpdate } from './commit-types.js';
import { conflict, sameLong, validateTableCommitRequirements }
  from './commit-validation.js';
import { validateCommitLayoutUpdate } from './commit-layout-validation.js';
import { applySnapshotRefs, applySnapshots } from './apply-commit-snapshots.js';

export { validateTableCommitRequirements } from './commit-validation.js';

interface CommitUpdateContext {
  lastAddedSchema?: number;
  lastAddedSpec?: number;
  lastAddedSortOrder?: number;
  snapshotLogTimestamp: TableMetadata['last-updated-ms'];
}

function applyTableSettings(
  metadata: TableMetadata,
  update: TableUpdate,
): TableMetadata | undefined {
  switch (update.action) {
    case 'assign-uuid':
      if (
        metadata['table-uuid'] !== undefined &&
        metadata['table-uuid'] !== update.uuid
      ) {
        conflict('Table UUID cannot be reassigned');
      }
      metadata['table-uuid'] = update.uuid;
      return metadata;
    case 'upgrade-format-version':
      if (!isUpgradeFormatVersion(update['format-version'])) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          `Unsupported format version ${update['format-version']}`,
        );
      }
      return upgradeTableMetadata(metadata, update['format-version']);
  }
}

function applySchemas(
  metadata: TableMetadata,
  update: TableUpdate,
  context: CommitUpdateContext,
): TableMetadata | undefined {
  switch (update.action) {
    case 'add-schema': {
      const schemas = metadata.schemas ?? [schemaFor(metadata)];
      const existing = schemas.find(
        (schema) => schema['schema-id'] === update.schema['schema-id'],
      );
      if (existing) {
        conflict(`Schema ID already exists: ${update.schema['schema-id']}`);
      }
      metadata.schemas = [...schemas, structuredClone(update.schema)];
      metadata['last-column-id'] = Math.max(
        metadata['last-column-id'],
        ...indexSchema(update.schema).keys(),
      );
      if (metadata['format-version'] === 1) {
        metadata.schema = structuredClone(update.schema);
      }
      context.lastAddedSchema = update.schema['schema-id'];
      return metadata;
    }
    case 'set-current-schema': {
      const schemaId = update['schema-id'] === -1
        ? context.lastAddedSchema : update['schema-id'];
      if (schemaId === undefined) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Cannot set the last added schema: no schema was added',
        );
      }
      const schema = (metadata.schemas ?? [schemaFor(metadata)]).find(
        (candidate) => candidate['schema-id'] === schemaId,
      );
      if (!schema) {
        conflict(`Schema ID does not exist: ${schemaId}`);
      }
      metadata['current-schema-id'] = schemaId;
      if (metadata['format-version'] === 1) {
        metadata.schema = schema;
      }
      return metadata;
    }
    case 'remove-schemas': {
      const removed = new Set(update['schema-ids']);
      metadata.schemas = (metadata.schemas ?? [schemaFor(metadata)]).filter(
        (schema) => !removed.has(schema['schema-id']),
      );
      return metadata;
    }
  }
}

function applyPartitioningAndSort(
  metadata: TableMetadata,
  update: TableUpdate,
  context: CommitUpdateContext,
): TableMetadata | undefined {
  switch (update.action) {
    case 'add-spec': {
      const specs = specsFor(metadata);
      if (specs.some((spec) => spec['spec-id'] === update.spec['spec-id'])) {
        conflict(`Partition spec ID already exists: ${update.spec['spec-id']}`);
      }
      validateCommitLayoutUpdate(metadata, update);
      metadata['last-partition-id'] = Math.max(
        metadata['last-partition-id'] ??
          initialLastAssignedPartitionFieldId,
        ...update.spec.fields.map((field) => field['field-id']),
      );
      metadata['partition-specs'] = [...specs, structuredClone(update.spec)];
      context.lastAddedSpec = update.spec['spec-id'];
      return metadata;
    }
    case 'set-default-spec': {
      const specId = update['spec-id'] === -1
        ? context.lastAddedSpec : update['spec-id'];
      if (specId === undefined) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Cannot set the last added spec: no spec was added',
        );
      }
      const spec = specsFor(metadata).find(
        (candidate) => candidate['spec-id'] === specId,
      );
      if (!spec) {
        conflict(`Partition spec does not exist: ${specId}`);
      }
      metadata['default-spec-id'] = specId;
      if (metadata['format-version'] === 1) {
        metadata['partition-spec'] = structuredClone(spec.fields);
      }
      return metadata;
    }
    case 'remove-partition-specs': {
      const removed = new Set(update['spec-ids']);
      metadata['partition-specs'] = specsFor(metadata).filter(
        (spec) => !removed.has(spec['spec-id']),
      );
      return metadata;
    }
    case 'add-sort-order': {
      const orders = metadata['sort-orders'] ?? [
        { 'order-id': 0, fields: [] },
      ];
      if (orders.some(
        (order) => order['order-id'] === update['sort-order']['order-id'],
      )) {
        conflict(
          `Sort order ID already exists: ${update['sort-order']['order-id']}`,
        );
      }
      validateCommitLayoutUpdate(metadata, update);
      metadata['sort-orders'] = [
        ...orders,
        structuredClone(update['sort-order']),
      ];
      context.lastAddedSortOrder = update['sort-order']['order-id'];
      return metadata;
    }
    case 'set-default-sort-order': {
      const sortOrderId = update['sort-order-id'] === -1
        ? context.lastAddedSortOrder : update['sort-order-id'];
      if (sortOrderId === undefined) {
        throw catalogError(
          'INVALID_ARGUMENT',
          'Cannot set the last added sort order: no sort order was added',
        );
      }
      metadata['default-sort-order-id'] = sortOrderId;
      return metadata;
    }
  }
}

function applyProperties(
  metadata: TableMetadata,
  update: TableUpdate,
): TableMetadata | undefined {
  switch (update.action) {
    case 'set-location':
      metadata.location = update.location;
      return metadata;
    case 'set-properties':
      metadata.properties = {
        ...metadata.properties,
        ...update.updates,
      };
      return metadata;
    case 'remove-properties': {
      const properties = { ...metadata.properties };
      for (const property of update.removals) {
        delete properties[property];
      }
      metadata.properties = properties;
      return metadata;
    }
  }
}

function applyStatisticsAndKeys(
  metadata: TableMetadata,
  update: TableUpdate,
): TableMetadata | undefined {
  switch (update.action) {
    case 'set-statistics': {
      const statistics = isArray(metadata.statistics)
        ? metadata.statistics : [];
      metadata.statistics = [
        ...statistics.filter((entry) => !isRecord(entry) || !sameLong(
          entry['snapshot-id'], update.statistics['snapshot-id'],
        )),
        structuredClone(update.statistics),
      ];
      return metadata;
    }
    case 'remove-statistics':
      metadata.statistics = (
        isArray(metadata.statistics) ? metadata.statistics : []
      ).filter((entry) => !isRecord(entry) || !sameLong(
        entry['snapshot-id'],
        update['snapshot-id'],
      ));
      return metadata;
    case 'set-partition-statistics':
      metadata['partition-statistics'] = [
        ...(metadata['partition-statistics'] ?? []).filter((entry) =>
          !sameLong(entry['snapshot-id'],
            update['partition-statistics']['snapshot-id']),
        ),
        structuredClone(update['partition-statistics']),
      ];
      return metadata;
    case 'remove-partition-statistics':
      metadata['partition-statistics'] = (
        metadata['partition-statistics'] ?? []
      ).filter((entry) => !sameLong(
        entry['snapshot-id'], update['snapshot-id'],
      ));
      return metadata;
    case 'add-encryption-key':
      metadata['encryption-keys'] = [
        ...(metadata['encryption-keys'] ?? []),
        structuredClone(update['encryption-key']),
      ];
      return metadata;
    case 'remove-encryption-key':
      metadata['encryption-keys'] = (
        metadata['encryption-keys'] ?? []
      ).filter((entry) => entry['key-id'] !== update['key-id']);
      return metadata;
  }
}

function applyUpdate(
  metadata: TableMetadata,
  update: TableUpdate,
  context: CommitUpdateContext,
): TableMetadata {
  const result = applyTableSettings(metadata, update)
    ?? applySchemas(metadata, update, context)
    ?? applyPartitioningAndSort(metadata, update, context)
    ?? applyProperties(metadata, update)
    ?? applySnapshotRefs(metadata, update)
    ?? applySnapshots(metadata, update)
    ?? applyStatisticsAndKeys(metadata, update);
  if (!result) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      `Unsupported table update action ${String(update.action)}`,
    );
  }
  return result;
}

export function applyTableCommit(
  base: DeepReadonly<TableMetadata>,
  requirements: readonly CommitRequirement[],
  updates: readonly TableUpdate[],
): TableMetadata {
  validateTableCommitRequirements(base, requirements);
  const mutableBase = parseMetadata(
    stringifyIcebergJson(base),
    base['table-uuid'] === undefined
      ? undefined
      : { expectedUuid: base['table-uuid'] },
  );
  return applyTableCommitUpdates(mutableBase, updates);
}

export function applyTableCommitUpdates(
  base: TableMetadata,
  updates: readonly TableUpdate[],
): TableMetadata {
  const candidate = structuredClone(base);
  let metadata = candidate;
  const context: CommitUpdateContext = {
    snapshotLogTimestamp: nextMetadataTimestamp(base['last-updated-ms']),
  };
  for (const update of updates) {
    metadata = applyUpdate(metadata, update, context);
  }
  const currentSnapshot = metadata.snapshots?.find(
    (snapshot) => snapshot['snapshot-id'] === metadata['current-snapshot-id'],
  );
  if (
    currentSnapshot &&
    currentSnapshot['snapshot-id'] !== base['current-snapshot-id'] &&
    currentSnapshot['snapshot-id'] !== -1n
  ) {
    const snapshotTimestamp = currentSnapshot['timestamp-ms'];
    metadata['last-updated-ms'] = context.snapshotLogTimestamp;
    const snapshotWasAdded = !base.snapshots?.some(
      (snapshot) => snapshot['snapshot-id'] === currentSnapshot['snapshot-id'],
    );
    metadata['snapshot-log'] = [
      ...(metadata['snapshot-log'] ?? []),
      {
        'snapshot-id': currentSnapshot['snapshot-id'],
        'timestamp-ms': snapshotWasAdded
          ? snapshotTimestamp
          : context.snapshotLogTimestamp,
      },
    ];
  }
  validateCurrentSchemaChange(base, metadata);
  return parseMetadata(
    stringifyIcebergJson(metadata),
    base['table-uuid'] === undefined
      ? undefined
      : { expectedUuid: base['table-uuid'] },
  );
}

function validateCurrentSchemaChange(
  base: TableMetadata,
  candidate: TableMetadata,
): void {
  if (
    base['table-uuid'] === undefined &&
    base['current-schema-id'] === -1 &&
    base.schemas?.length === 0 &&
    base.schema === undefined
  ) {
    return;
  }
  const originalSchema = schemaFor(base);
  const currentSchema = schemaFor(candidate);
  if (
    stringifyIcebergJson(originalSchema) ===
    stringifyIcebergJson(currentSchema)
  ) {
    return;
  }
  const validationBase = {
    ...candidate,
    schemas: base.schemas ?? [originalSchema],
    'last-column-id': base['last-column-id'],
  };
  if (base['current-schema-id'] !== undefined) {
    validationBase['current-schema-id'] = base['current-schema-id'];
  } else {
    delete validationBase['current-schema-id'];
    validationBase.schema = originalSchema;
  }
  // The REST commit payload does not include the client's validation flag.
  validateSchemaChange(validationBase, currentSchema, true);
}
