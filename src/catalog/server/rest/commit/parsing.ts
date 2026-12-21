import { catalogError } from '../../../errors.js';
import { constraintStatuses } from '../../../../metadata/schema/constraints.js';
import type {
  ConstraintStatuses,
} from '../../../../metadata/schema/constraints.js';
import { validateSchema } from '../../../../metadata/schema/schema.js';
import {
  tableStatisticsFile,
} from '../../../../metadata/metrics/statistics.js';
import type {
  EncryptedKey,
  FormatVersion,
  LongLike,
  PartitionStatisticsFile,
  Snapshot,
} from '../../../../metadata/types.js';
import { asLong, integer } from '../../../../metadata/schema/values.js';
import type {
  CommitRequirement, TableUpdate,
} from '../../../rest/commit-types.js';
import { parsePartitionSpec, parseSortOrder } from './layout-parsing.js';
import {
  integerArray,
  record,
  string,
  stringArray,
  stringMap,
} from '../transport/protocol.js';

export function hasCreateRequirement(value: unknown): boolean {
  return Array.isArray(value) && value.some((requirement: unknown) =>
    typeof requirement === 'object' &&
    requirement !== null &&
    Reflect.get(requirement, 'type') === 'assert-create',
  );
}

export function hasFileBearingUpdate(value: unknown): boolean {
  return Array.isArray(value) && value.some((update: unknown) => {
    if (typeof update !== 'object' || update === null) {
      return false;
    }
    const action: unknown = Reflect.get(update, 'action');
    return action === 'add-snapshot' || action === 'set-statistics' ||
      action === 'set-partition-statistics';
  });
}

export function parseCommitRequirement(value: unknown): CommitRequirement {
  const requirement = record(value, 'commit requirement');
  const type = string(requirement.type, 'commit requirement type');
  switch (type) {
    case 'assert-create':
      return { type };
    case 'assert-table-uuid':
      return { type, uuid: string(requirement.uuid, 'table UUID') };
    case 'assert-ref-snapshot-id': {
      const snapshotId = requirement['snapshot-id'];
      return {
        type,
        ref: string(requirement.ref, 'snapshot reference'),
        'snapshot-id': snapshotId === null
          ? null
          : asLong(snapshotId, 'snapshot ID'),
      };
    }
    case 'assert-last-assigned-field-id':
      return {
        type,
        'last-assigned-field-id': integer(
          requirement['last-assigned-field-id'], 'last assigned field ID',
        ),
      };
    case 'assert-current-schema-id':
      return {
        type,
        'current-schema-id': integer(
          requirement['current-schema-id'], 'current schema ID',
        ),
      };
    case 'assert-last-assigned-partition-id':
      return {
        type,
        'last-assigned-partition-id': integer(
          requirement['last-assigned-partition-id'],
          'last assigned partition ID',
        ),
      };
    case 'assert-default-spec-id':
      return {
        type,
        'default-spec-id': integer(
          requirement['default-spec-id'], 'default spec ID',
        ),
      };
    case 'assert-default-sort-order-id':
      return {
        type,
        'default-sort-order-id': integer(
          requirement['default-sort-order-id'], 'default sort order ID',
        ),
      };
    default:
      throw catalogError(
        'UNSUPPORTED_FEATURE', `Unsupported commit requirement ${type}`,
      );
  }
}

export function parseTableUpdate(value: unknown): TableUpdate {
  const update = record(value, 'table update');
  const action = string(update.action, 'table update action');
  switch (action) {
    case 'assign-uuid':
      return { action, uuid: string(update.uuid, 'table UUID') };
    case 'upgrade-format-version':
      return {
        action,
        'format-version': parseFormatVersion(update['format-version']),
      };
    case 'add-schema': {
      const schema = record(update.schema, 'table schema');
      validateSchema(schema);
      return { action, schema };
    }
    case 'set-location':
      return { action, location: string(update.location, 'table location') };
    case 'set-properties':
      return { action, updates: stringMap(update.updates, 'table properties') };
    case 'remove-properties':
      return {
        action,
        removals: stringArray(update.removals, 'table property removals'),
      };
    case 'set-current-schema':
      return {
        action,
        'schema-id': integer(update['schema-id'], 'schema ID'),
      };
    case 'remove-schemas':
      return {
        action,
        'schema-ids': integerArray(update['schema-ids'], 'schema IDs'),
      };
    case 'add-spec':
      return { action, spec: parsePartitionSpec(update.spec) };
    case 'set-default-spec':
      return {
        action,
        'spec-id': integer(update['spec-id'], 'partition spec ID'),
      };
    case 'remove-partition-specs':
      return {
        action,
        'spec-ids': integerArray(update['spec-ids'], 'partition spec IDs'),
      };
    case 'add-sort-order':
      return { action, 'sort-order': parseSortOrder(update['sort-order']) };
    case 'set-default-sort-order':
      return {
        action,
        'sort-order-id': integer(
          update['sort-order-id'], 'sort order ID',
        ),
      };
    case 'set-snapshot-ref':
      return parseSetSnapshotRef(action, update);
    case 'remove-snapshot-ref':
      return {
        action,
        'ref-name': string(update['ref-name'], 'snapshot reference'),
      };
    case 'add-snapshot':
      return { action, snapshot: parseSnapshot(update.snapshot) };
    case 'remove-snapshots':
      return {
        action,
        'snapshot-ids': longArray(update['snapshot-ids'], 'snapshot IDs'),
      };
    case 'set-statistics':
      return { action, statistics: tableStatisticsFile(update.statistics) };
    case 'remove-statistics':
      return {
        action,
        'snapshot-id': asLong(update['snapshot-id'], 'snapshot ID'),
      };
    case 'set-partition-statistics':
      return {
        action,
        'partition-statistics': parsePartitionStatistics(
          update['partition-statistics'],
        ),
      };
    case 'remove-partition-statistics':
      return {
        action,
        'snapshot-id': asLong(update['snapshot-id'], 'snapshot ID'),
      };
    case 'add-encryption-key':
      return {
        action,
        'encryption-key': parseEncryptedKey(update['encryption-key']),
      };
    case 'remove-encryption-key':
      return {
        action,
        'key-id': string(update['key-id'], 'encryption key ID'),
      };
    default:
      throw catalogError(
        'UNSUPPORTED_FEATURE', `Unsupported table update ${action}`,
      );
  }
}

function parseFormatVersion(value: unknown): FormatVersion {
  switch (integer(value, 'format version')) {
    case 1:
      return 1;
    case 2:
      return 2;
    case 3:
      return 3;
    case 4:
      return 4;
    default:
      throw catalogError('INVALID_ARGUMENT', 'Invalid format version');
  }
}

function parseSetSnapshotRef(
  action: 'set-snapshot-ref',
  update: Record<string, unknown>,
): Extract<TableUpdate, { action: 'set-snapshot-ref' }> {
  const type = update.type;
  if (type !== 'branch' && type !== 'tag') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid snapshot reference');
  }
  return {
    action,
    'ref-name': string(update['ref-name'], 'snapshot reference'),
    type,
    'snapshot-id': asLong(update['snapshot-id'], 'snapshot ID'),
    ...(update['min-snapshots-to-keep'] !== undefined && {
      'min-snapshots-to-keep': integer(
        update['min-snapshots-to-keep'], 'min snapshots to keep',
      ),
    }),
    ...(update['max-snapshot-age-ms'] !== undefined && {
      'max-snapshot-age-ms': asLong(
        update['max-snapshot-age-ms'], 'max snapshot age',
      ),
    }),
    ...(update['max-ref-age-ms'] !== undefined && {
      'max-ref-age-ms': asLong(update['max-ref-age-ms'], 'max ref age'),
    }),
  };
}

function longArray(value: unknown, label: string): LongLike[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', `Expected ${label}`);
  }
  const values: unknown[] = value;
  return values.map((item) => asLong(item, label));
}

function parseConstraintStatuses(value: unknown): ConstraintStatuses {
  const source = record(value, 'constraint statuses');
  const allowed = new Set<string>(constraintStatuses);
  if (Object.keys(source).some((key) => !allowed.has(key))) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid constraint status');
  }
  return {
    ...(source.validated !== undefined && {
      validated: integerArray(source.validated, 'validated constraint IDs'),
    }),
    ...(source.valid !== undefined && {
      valid: integerArray(source.valid, 'valid constraint IDs'),
    }),
    ...(source.invalid !== undefined && {
      invalid: integerArray(source.invalid, 'invalid constraint IDs'),
    }),
    ...(source.unvalidated !== undefined && {
      unvalidated: integerArray(
        source.unvalidated, 'unvalidated constraint IDs',
      ),
    }),
  };
}

function parseSnapshot(value: unknown): Snapshot<LongLike> {
  const source = record(value, 'snapshot');
  if (
    source['root-size-in-bytes'] !== undefined &&
    source['root-manifest'] === undefined
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Root size in bytes requires a root manifest',
    );
  }
  const base = {
    'snapshot-id': asLong(source['snapshot-id'], 'snapshot ID'),
    'timestamp-ms': asLong(source['timestamp-ms'], 'snapshot timestamp'),
    ...(source['parent-snapshot-id'] !== undefined && {
      'parent-snapshot-id': asLong(
        source['parent-snapshot-id'], 'parent snapshot ID',
      ),
    }),
    ...(source['sequence-number'] !== undefined && {
      'sequence-number': asLong(source['sequence-number'], 'sequence number'),
    }),
    ...(source.summary !== undefined && {
      summary: stringMap(source.summary, 'snapshot summary'),
    }),
    ...(source['schema-id'] !== undefined && {
      'schema-id': integer(source['schema-id'], 'snapshot schema ID'),
    }),
    ...(source['first-row-id'] !== undefined && {
      'first-row-id': asLong(source['first-row-id'], 'first row ID'),
    }),
    ...(source['added-rows'] !== undefined && {
      'added-rows': asLong(source['added-rows'], 'added rows'),
    }),
    ...(source['key-id'] !== undefined && {
      'key-id': string(source['key-id'], 'snapshot key ID'),
    }),
    ...(source['encrypted-key-metadata'] !== undefined && {
      'encrypted-key-metadata': string(
        source['encrypted-key-metadata'], 'snapshot encrypted key metadata',
      ),
    }),
    ...(source['encrypted-by-id'] !== undefined && {
      'encrypted-by-id': string(
        source['encrypted-by-id'], 'snapshot wrapping key ID',
      ),
    }),
    ...(source['constraint-statuses'] !== undefined && {
      'constraint-statuses': parseConstraintStatuses(
        source['constraint-statuses'],
      ),
    }),
  };
  const variants = [
    source['root-manifest'] !== undefined,
    source['manifest-list'] !== undefined,
    source.manifests !== undefined,
  ].filter(Boolean).length;
  if (variants !== 1) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Expected one snapshot manifest reference',
    );
  }
  if (source['root-manifest'] !== undefined) {
    const rootSize = asLong(
      source['root-size-in-bytes'],
      'root size in bytes',
    );
    if (rootSize < 0n) {
      throw catalogError(
        'INVALID_ARGUMENT', 'Root size in bytes cannot be negative',
      );
    }
    return {
      ...base,
      'root-manifest': string(source['root-manifest'], 'root manifest'),
      'root-size-in-bytes': rootSize,
    };
  }
  if (source['manifest-list'] !== undefined) {
    return {
      ...base,
      'manifest-list': string(source['manifest-list'], 'manifest list'),
    };
  }
  return { ...base, manifests: stringArray(source.manifests, 'manifests') };
}

function parsePartitionStatistics(value: unknown): PartitionStatisticsFile {
  const file = record(value, 'partition statistics file');
  return {
    'snapshot-id': asLong(file['snapshot-id'], 'snapshot ID'),
    'statistics-path': string(file['statistics-path'], 'statistics path'),
    'file-size-in-bytes': asLong(
      file['file-size-in-bytes'], 'statistics file size',
    ),
  };
}

function parseEncryptedKey(value: unknown): EncryptedKey {
  const key = record(value, 'encryption key');
  return {
    'key-id': string(key['key-id'], 'encryption key ID'),
    'encrypted-key-metadata': string(
      key['encrypted-key-metadata'], 'encrypted key metadata',
    ),
    ...(key['encrypted-by-id'] !== undefined && {
      'encrypted-by-id': string(key['encrypted-by-id'], 'encryption provider'),
    }),
    ...(key.properties !== undefined && {
      properties: stringMap(key.properties, 'encryption key properties'),
    }),
  };
}
