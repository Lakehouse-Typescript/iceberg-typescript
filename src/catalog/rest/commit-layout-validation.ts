import { indexSchema, schemaFor, transformSourceIds } from
  '../../metadata/index.js';
import { validateSortOrderWrite } from '../../metadata/partitioning/layout.js';
import type { TableMetadata } from '../../metadata/index.js';
import { validateSpec } from '../../partition/spec.js';
import type { TableUpdate } from './commit-types.js';
import { conflict } from './commit-validation.js';

export function validateCommitLayoutUpdate(
  metadata: TableMetadata,
  update: TableUpdate,
): void {
  if (update.action === 'add-spec') {
    validateSpec(
      schemaFor(metadata),
      update.spec,
      metadata['format-version'],
    );
    return;
  }
  if (update.action !== 'add-sort-order') {
    return;
  }

  const schema = schemaFor(metadata);
  const schemaFields = indexSchema(schema);
  for (const field of update['sort-order'].fields) {
    const sourceIds = transformSourceIds(field);
    if (!sourceIds.length || sourceIds.some((id) => !schemaFields.has(id))) {
      conflict('Sort order references an unknown source column');
    }
  }
  validateSortOrderWrite(
    schema,
    update['sort-order'],
    metadata['format-version'],
  );
}
