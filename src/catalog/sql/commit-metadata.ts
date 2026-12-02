import { catalogCommitConflictError } from '../errors.js';
import {
  metadataCleanupEnabled,
} from '../../table/local/metadata.js';
import { localTableCommit, metadataHistory } from '../../table/setup.js';
import type { LocalTableCommitStore } from '../../table/local-table.js';
import { nextMetadataTimestamp } from '../../metadata/values.js';
import type { TableMetadata } from '../../metadata/index.js';
import type {
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../types.js';

export async function commitTableMetadata(
  store: LocalTableCommitStore,
  expectedMetadataLocation: string,
  proposed: TableMetadata,
  options: TableMetadataCommitOptions = {},
): Promise<TableMetadataCommitResult> {
  options.signal?.throwIfAborted();
  const current = await store.load();
  if (current.location !== expectedMetadataLocation) {
    throw catalogCommitConflictError(
      'Table metadata changed before publication',
    );
  }
  const currentUuid = current.state['table-uuid'];
  if (currentUuid !== undefined && currentUuid !== proposed['table-uuid']) {
    throw catalogCommitConflictError(
      'Table UUID changed before publication',
      'COMMIT_BASE_REPLACED',
    );
  }

  const state: TableMetadata = {
    ...proposed,
    'last-updated-ms': nextMetadataTimestamp(
      current.state['last-updated-ms'],
      proposed['last-updated-ms'],
    ),
    'metadata-log': metadataHistory(
      current.state,
      current.location,
      proposed,
    ),
  };
  const commit = localTableCommit(state, current.version + 1);
  const location = await store.commit(
    current.location,
    commit.version,
    commit.contents,
    commit.codec,
    commit.state,
    metadataCleanupEnabled(commit.state) ? current.state : undefined,
    async () => options.signal?.throwIfAborted(),
  );
  return { metadata: commit.state, metadataLocation: location };
}
