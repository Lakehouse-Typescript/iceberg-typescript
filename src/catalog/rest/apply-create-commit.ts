import { catalogError } from '../errors.js';
import { createMetadata } from '../../metadata/schema/schema-json.js';
import {
  defaultFormatVersion,
  isRecord,
} from '../../metadata/schema/values.js';
import type { TableMetadata, Schema } from '../../metadata/index.js';
import { initialLastAssignedPartitionFieldId }
  from '../../partition/field-ids.js';
import type { CommitRequirement, TableUpdate } from './commit-types.js';
import { applyTableCommitUpdates } from './apply-commit.js';

export function applyTableCreateCommit(
  requirements: readonly CommitRequirement[],
  updates: readonly TableUpdate[],
): TableMetadata {
  if (
    !requirements.length ||
    requirements.some((requirement) =>
      !isRecord(requirement) || requirement.type !== 'assert-create',
    )
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Table creation only supports assert-create requirements',
    );
  }
  const formatVersion = updates.find(
    (update) => update.action === 'upgrade-format-version',
  )?.['format-version'] ?? defaultFormatVersion;
  const emptySchema: Schema = {
    type: 'struct', 'schema-id': 0, fields: [],
  };
  const base = createMetadata(
    'file:///iceberg-rest-create', emptySchema, { formatVersion },
  );
  delete base['table-uuid'];
  base.schemas = [];
  delete base.schema;
  base['current-schema-id'] = -1;
  base['default-spec-id'] = -1;
  base['last-partition-id'] = initialLastAssignedPartitionFieldId;
  if (formatVersion === 1) {
    delete base['partition-specs'];
    delete base['partition-spec'];
  } else {
    base['partition-specs'] = [];
    delete base['partition-spec'];
  }
  base['sort-orders'] = [];
  base['default-sort-order-id'] = -1;
  return applyTableCommitUpdates(base, updates);
}
