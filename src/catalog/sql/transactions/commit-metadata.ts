import { catalogCommitConflictError } from '../../errors.js';
import {
  metadataCleanupEnabled,
} from '../../../table/local/metadata.js';
import { localTableCommit, metadataHistory } from '../../../table/setup.js';
import type { LocalTableCommitStore } from '../../../table/local-table.js';
import { nextMetadataTimestamp } from '../../../metadata/schema/values.js';
import type { TableMetadata } from '../../../metadata/index.js';
import type {
  TableMetadataCommitOptions,
  TableMetadataCommitResult,
} from '../../types.js';

function committedSnapshotLog(
  current: TableMetadata,
  proposed: TableMetadata,
  timestamp: TableMetadata['last-updated-ms'],
): TableMetadata['snapshot-log'] {
  const snapshotId = proposed['current-snapshot-id'];
  const log = proposed['snapshot-log'];
  const last = log?.at(-1);
  if (
    !log || snapshotId == null ||
    snapshotId === current['current-snapshot-id'] ||
    last?.['snapshot-id'] !== snapshotId
  ) {
    return log;
  }
  if (!current.snapshots?.some(
    (snapshot) => snapshot['snapshot-id'] === snapshotId,
  )) {
    return log;
  }
  return [
    ...log.slice(0, -1),
    { ...last, 'timestamp-ms': timestamp },
  ];
}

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

  const lastUpdated = nextMetadataTimestamp(
    current.state['last-updated-ms'],
    proposed['last-updated-ms'],
  );
  const snapshotLog = committedSnapshotLog(
    current.state, proposed, lastUpdated,
  );
  const state: TableMetadata = {
    ...proposed,
    'last-updated-ms': lastUpdated,
    ...(snapshotLog !== undefined && { 'snapshot-log': snapshotLog }),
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
