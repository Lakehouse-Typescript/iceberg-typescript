import { CommitConflictError } from '../commit/errors.js';
import { schemaFor } from '../metadata/index.js';
import type { LongLike, SchemaInput, TableMetadata }
  from '../metadata/index.js';
import { assertSchemaFields } from '../metadata/schema/binding.js';
import { cloneSchema } from '../metadata/schema/schema.js';
import {
  matchesExpectedSnapshot,
  writeBranchSnapshot,
} from '../metadata/snapshot/index.js';

export interface WriteRequirements {
  /** Require the branch head to match. Use null when it has no snapshot. */
  expectedSnapshotId?: LongLike | null | undefined;
  /** Require these field IDs, names, types and nullability at publication. */
  expectedSchema?: SchemaInput;
}

/** Capture caller-owned requirements before the first asynchronous step. */
export function snapshotSchemaGuard<T extends WriteRequirements>(
  options: T,
): T {
  const settings = { ...options };
  if (settings.expectedSchema) {
    settings.expectedSchema = cloneSchema(settings.expectedSchema);
  }
  return settings;
}

/** Check the target of the current operation, including transaction replay. */
export function assertWriteRequirements(
  metadata: TableMetadata,
  branch: string,
  { expectedSnapshotId, expectedSchema }: WriteRequirements,
  operation: string,
): void {
  if (expectedSnapshotId !== undefined && !matchesExpectedSnapshot(
    writeBranchSnapshot(metadata, branch), expectedSnapshotId,
    'expected snapshot ID',
  )) {
    throw new CommitConflictError(`${operation} branch head changed`);
  }
  if (expectedSchema) {
    assertSchemaFields(expectedSchema, schemaFor(metadata));
  }
}
