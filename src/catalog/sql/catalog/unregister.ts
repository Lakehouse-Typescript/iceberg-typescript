import { catalogCommitConflictError } from '../../errors.js';
import type { TableMetadataCommitResult } from '../../types.js';
import { isSameLocation } from '../locations/location.js';

const maximumUnregisterAttempts = 4;

function sameTable(
  previous: TableMetadataCommitResult,
  current: TableMetadataCommitResult,
): boolean {
  const uuid = previous.metadata['table-uuid'];
  const identityMatches = uuid === undefined
    ? current.metadata['metadata-log']?.some(({ 'metadata-file': file }) =>
      isSameLocation(file, previous.metadataLocation)) === true
    : uuid.toLowerCase() === current.metadata['table-uuid']?.toLowerCase();
  return identityMatches &&
    isSameLocation(previous.metadata.location, current.metadata.location);
}

export async function unregisterTableAtHead(
  read: () => Promise<TableMetadataCommitResult>,
  detach: (head: TableMetadataCommitResult) => boolean | Promise<boolean>,
  signal?: AbortSignal,
): Promise<TableMetadataCommitResult> {
  signal?.throwIfAborted();
  let head = await read();
  for (let attempt = 1; attempt <= maximumUnregisterAttempts; attempt++) {
    signal?.throwIfAborted();
    if (await detach(head)) {
      return head;
    }
    if (attempt < maximumUnregisterAttempts) {
      signal?.throwIfAborted();
      const latest = await read();
      if (!sameTable(head, latest)) {
        break;
      }
      head = latest;
    }
  }
  throw catalogCommitConflictError('Table metadata changed before unregister');
}
