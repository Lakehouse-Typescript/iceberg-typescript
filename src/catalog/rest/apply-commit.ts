import { catalogError } from '../errors.js';
import {
  asLong,
  indexSchema,
  mainBranch,
  parseMetadata,
  schemaFor,
  specsFor,
  stringifyIcebergJson,
} from '../../metadata/index.js';
import type {
  DeepReadonly,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import {
  isArray,
  isRecord,
  isUpgradeFormatVersion,
  nextMetadataTimestamp,
} from '../../metadata/values.js';
import { initialLastAssignedPartitionFieldId }
  from '../../partition/field-ids.js';
import { upgradeTableMetadata } from '../../table-evolution/index.js';
import type { CommitRequirement, TableUpdate } from './commit-types.js';
import { conflict, sameLong, validateTableCommitRequirements }
  from './commit-validation.js';
import { validateCommitLayoutUpdate } from './commit-layout-validation.js';

export { validateTableCommitRequirements } from './commit-validation.js';

interface CommitUpdateContext {
  lastAddedSchema?: number;
  lastAddedSpec?: number;
  lastAddedSortOrder?: number;
  addedSnapshots: Set<string>;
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
        conflict('Cannot set the last added schema: no schema was added');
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
        conflict('Cannot set the last added spec: no spec was added');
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
        conflict(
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

function applySnapshotRefs(
  metadata: TableMetadata,
  update: TableUpdate,
  context: CommitUpdateContext,
): TableMetadata | undefined {
  switch (update.action) {
    case 'set-snapshot-ref': {
      const snapshotId = asLong(update['snapshot-id'], 'snapshot ID');
      if (metadata['format-version'] > 1) {
        metadata.refs = {
          ...metadata.refs,
          [update['ref-name']]: {
            type: update.type,
            'snapshot-id': snapshotId,
            ...(update['min-snapshots-to-keep'] !== undefined && {
              'min-snapshots-to-keep': update['min-snapshots-to-keep'],
            }),
            ...(update['max-snapshot-age-ms'] !== undefined && {
              'max-snapshot-age-ms': update['max-snapshot-age-ms'],
            }),
            ...(update['max-ref-age-ms'] !== undefined && {
              'max-ref-age-ms': update['max-ref-age-ms'],
            }),
          },
        };
      }
      if (update['ref-name'] === mainBranch) {
        const previousSnapshotId = metadata['current-snapshot-id'];
        metadata['current-snapshot-id'] = snapshotId;
        const snapshot = metadata.snapshots?.find(
          (entry) => entry['snapshot-id'] === snapshotId,
        );
        if (snapshot && previousSnapshotId !== snapshotId) {
          metadata['snapshot-log'] = [
            ...(metadata['snapshot-log'] ?? []),
            {
              'snapshot-id': snapshotId,
              'timestamp-ms': context.addedSnapshots.has(String(snapshotId))
                ? snapshot['timestamp-ms']
                : context.snapshotLogTimestamp,
            },
          ];
        }
      }
      return metadata;
    }
    case 'remove-snapshot-ref': {
      if (metadata.refs) {
        const refs = { ...metadata.refs };
        delete refs[update['ref-name']];
        metadata.refs = refs;
      }
      if (update['ref-name'] === mainBranch) {
        metadata['current-snapshot-id'] =
          metadata['format-version'] >= 3 ? null : -1n;
      }
      return metadata;
    }
  }
}

function applySnapshots(
  metadata: TableMetadata,
  update: TableUpdate,
  context: CommitUpdateContext,
): TableMetadata | undefined {
  switch (update.action) {
    case 'add-snapshot': {
      const {
        'snapshot-id': id,
        'timestamp-ms': timestamp,
        'parent-snapshot-id': parent,
        'sequence-number': sequence,
        'first-row-id': first,
        'added-rows': added,
        ...supplied
      } = structuredClone(update.snapshot);
      const snapshot: Snapshot = {
        ...supplied,
        'snapshot-id': asLong(id, 'snapshot ID'),
        'timestamp-ms': asLong(timestamp, 'timestamp-ms'),
        ...(parent !== undefined && {
          'parent-snapshot-id': asLong(parent, 'parent snapshot ID'),
        }),
        ...(sequence !== undefined && {
          'sequence-number': asLong(sequence, 'sequence number'),
        }),
        ...(first !== undefined && {
          'first-row-id': asLong(first, 'first row ID'),
        }),
        ...(added !== undefined && {
          'added-rows': asLong(added, 'added rows'),
        }),
      };
      const snapshotId = snapshot['snapshot-id'];
      if (metadata.snapshots?.some(
        (snapshot) => snapshot['snapshot-id'] === snapshotId,
      )) {
        conflict(`Snapshot ID already exists: ${snapshotId}`);
      }
      let nextRowId: bigint | undefined;
      if (metadata['format-version'] >= 3) {
        const firstRowId = snapshot['first-row-id'];
        const addedRows = snapshot['added-rows'];
        if (firstRowId === undefined || addedRows === undefined) {
          throw catalogError(
            'INVALID_METADATA',
            'Snapshot row lineage is missing first-row-id or added-rows',
          );
        }
        const currentNextRowId = asLong(
          metadata['next-row-id'], 'next row ID',
        );
        if (firstRowId !== currentNextRowId) {
          conflict(
            `Snapshot first-row-id ${firstRowId} does not match table ` +
              `next-row-id ${currentNextRowId}`,
          );
        }
        nextRowId = asLong(
          currentNextRowId + addedRows,
          'next row ID',
        );
      }
      metadata.snapshots = [
        ...(metadata.snapshots ?? []),
        snapshot,
      ];
      context.addedSnapshots.add(String(snapshotId));
      if (snapshot['sequence-number'] !== undefined) {
        metadata['last-sequence-number'] = snapshot['sequence-number'];
      }
      if (nextRowId !== undefined) {
        metadata['next-row-id'] = nextRowId;
      }
      return metadata;
    }
    case 'remove-snapshots': {
      const removed = new Set(update['snapshot-ids'].map(String));
      const snapshots = metadata.snapshots ?? [];
      const expired = new Set(
        snapshots
          .filter((snapshot) => removed.has(String(snapshot['snapshot-id'])))
          .map((snapshot) => String(snapshot['snapshot-id'])),
      );
      const retained = snapshots.filter(
        (snapshot) => !removed.has(String(snapshot['snapshot-id'])),
      );
      metadata.snapshots = retained;
      const retainedIds = new Set(
        retained.map((snapshot) => String(snapshot['snapshot-id'])),
      );
      if (expired.size && metadata['snapshot-log']) {
        const history: NonNullable<TableMetadata['snapshot-log']> = [];
        for (const entry of metadata['snapshot-log']) {
          if (!retainedIds.has(String(entry['snapshot-id']))) {
            history.length = 0;
          } else {
            history.push(entry);
          }
        }
        metadata['snapshot-log'] = history;
      }
      const referencesExpiredSnapshot = (entry: unknown): boolean =>
        isRecord(entry) && expired.has(String(entry['snapshot-id']));
      if (isArray(metadata.statistics)) {
        metadata.statistics = metadata.statistics.filter(
          (entry) => !referencesExpiredSnapshot(entry),
        );
      }
      if (metadata['partition-statistics']) {
        metadata['partition-statistics'] =
          metadata['partition-statistics'].filter(
            (entry) => !referencesExpiredSnapshot(entry),
          );
      }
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
    ?? applySnapshotRefs(metadata, update, context)
    ?? applySnapshots(metadata, update, context)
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
    addedSnapshots: new Set(),
    snapshotLogTimestamp: nextMetadataTimestamp(base['last-updated-ms']),
  };
  for (const update of updates) {
    metadata = applyUpdate(metadata, update, context);
  }
  return parseMetadata(
    stringifyIcebergJson(metadata),
    base['table-uuid'] === undefined
      ? undefined
      : { expectedUuid: base['table-uuid'] },
  );
}
