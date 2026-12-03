import { catalogError } from '../errors.js';
import { asLong, mainBranch, schemaFor } from '../../metadata/index.js';
import type { DeepReadonly, TableMetadata } from '../../metadata/index.js';
import { initialLastAssignedPartitionFieldId }
  from '../../partition/field-ids.js';
import type { CommitRequirement } from './commit-types.js';

export function conflict(message: string): never {
  throw catalogError('COMMIT_CONFLICT', message);
}

export function sameLong(first: unknown, second: unknown): boolean {
  if (first === null || second === null) {
    return first === second;
  }
  if (first === undefined || second === undefined) {
    return first === second;
  }
  try {
    return asLong(first, 'commit requirement') ===
      asLong(second, 'commit requirement');
  } catch {
    return false;
  }
}

function currentRefSnapshotId(
  metadata: DeepReadonly<TableMetadata>,
  ref: string,
): unknown {
  const stored = metadata.refs?.[ref]?.['snapshot-id'];
  if (stored !== undefined) {
    return stored;
  }
  if (ref === mainBranch) {
    const current = metadata['current-snapshot-id'];
    return current == null || sameLong(current, -1n) ? null : current;
  }
  return null;
}

export function validateTableCommitRequirements(
  metadata: DeepReadonly<TableMetadata>,
  requirements: readonly CommitRequirement[],
): void {
  for (const requirement of requirements) {
    const type: string = requirement.type;
    switch (requirement.type) {
      case 'assert-create':
        conflict('Table already exists');
      case 'assert-table-uuid':
        if (metadata['table-uuid']?.toLowerCase() !==
          requirement.uuid.toLowerCase()) {
          conflict('Table UUID changed');
        }
        break;
      case 'assert-ref-snapshot-id':
        if (!sameLong(
          currentRefSnapshotId(metadata, requirement.ref),
          requirement['snapshot-id'],
        )) {
          conflict(`Snapshot reference changed: ${requirement.ref}`);
        }
        break;
      case 'assert-last-assigned-field-id':
        if (metadata['last-column-id'] !==
          requirement['last-assigned-field-id']) {
          conflict('Last assigned field ID changed');
        }
        break;
      case 'assert-current-schema-id':
        if (schemaFor(metadata)['schema-id'] !==
          requirement['current-schema-id']) {
          conflict('Current schema changed');
        }
        break;
      case 'assert-last-assigned-partition-id':
        if ((metadata['last-partition-id'] ??
          initialLastAssignedPartitionFieldId) !==
          requirement['last-assigned-partition-id']) {
          conflict('Last assigned partition field ID changed');
        }
        break;
      case 'assert-default-spec-id':
        if ((metadata['default-spec-id'] ?? 0) !==
          requirement['default-spec-id']) {
          conflict('Default partition spec changed');
        }
        break;
      case 'assert-default-sort-order-id':
        if ((metadata['default-sort-order-id'] ?? 0) !==
          requirement['default-sort-order-id']) {
          conflict('Default sort order changed');
        }
        break;
      default:
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          `Unsupported commit requirement ${type}`,
        );
    }
  }
}
