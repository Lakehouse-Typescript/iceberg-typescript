import { deletedTabularTimestamp } from '../catalog/deleted-tabulars.js';
import {
  defaultTaskAttempts,
  newCatalogTaskId,
  serializeTaskJson,
} from './index.js';
import { string } from '../../../metadata/schema/values.js';

export const pendingDeletedTabularPurgeTasksQuery =
  'SELECT deleted.deleted_id, deleted.catalog_name, ' +
  'deleted.deleted_at_ms, deleted.expires_at_ms ' +
  'FROM iceberg_catalog_deleted_tabulars AS deleted WHERE NOT EXISTS (' +
  'SELECT 1 FROM iceberg_catalog_tasks AS task WHERE ' +
  'task.catalog_name = deleted.catalog_name AND task.dedupe_key = ' +
  '\'deleted-tabular-purge:\' || deleted.deleted_id)';

export function deletedTabularPurgeTaskFromRow(
  row: Record<string, unknown>,
): {
  taskId: string;
  catalogName: string;
  payloadJson: string;
  maxAttempts: number;
  availableAt: number;
  createdAt: number;
  dedupeKey: string;
} | undefined {
  const deletedId = string(row.deleted_id, 'deleted object ID');
  const catalogName = string(row.catalog_name, 'catalog name');
  const deletedAt = deletedTabularTimestamp(
    row.deleted_at_ms, 'deletion time',
  );
  const expiresAt = deletedTabularTimestamp(
    row.expires_at_ms, 'expiration time',
  );
  if (expiresAt <= deletedAt) {
    return;
  }
  return {
    taskId: newCatalogTaskId(),
    catalogName,
    payloadJson: serializeTaskJson(
      { limit: 100 }, 'catalog task payload',
    ),
    maxAttempts: defaultTaskAttempts,
    availableAt: expiresAt,
    createdAt: deletedAt,
    dedupeKey: 'deleted-tabular-purge:' + deletedId,
  };
}
