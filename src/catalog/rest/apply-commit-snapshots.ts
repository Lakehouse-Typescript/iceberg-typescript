import { assertSnapshotRefsWritable } from '../../metadata/snapshot/index.js';
import { catalogError } from '../errors.js';
import { asLong, mainBranch } from '../../metadata/index.js';
import type {
  LongLike,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { isArray, isRecord } from '../../metadata/schema/values.js';
import type { TableUpdate } from './commit-types.js';
import { conflict } from './commit-validation.js';

export function applySnapshotRefs(
  metadata: TableMetadata,
  update: TableUpdate,
): TableMetadata | undefined {
  switch (update.action) {
    case 'set-snapshot-ref': {
      if (update['ref-name'] !== mainBranch) {
        assertSnapshotRefsWritable(metadata);
      }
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
        metadata['current-snapshot-id'] = snapshotId;
      }
      return metadata;
    }
    case 'remove-snapshot-ref': {
      if (update['ref-name'] !== mainBranch) {
        assertSnapshotRefsWritable(metadata);
      }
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

/**
 * A writer that prepared its snapshot before another commit (for example a
 * staged WAP snapshot that left main alone) carries a stale sequence number.
 * Sequence numbers must grow, so that writer has to refresh and retry, as
 * with any other concurrent commit.
 */
function assertSequenceAdvances(
  metadata: TableMetadata,
  snapshot: Snapshot,
): void {
  const sequenceNumber = snapshot['sequence-number'];
  const lastSequenceNumber = metadata['last-sequence-number'];
  if (
    metadata['format-version'] >= 2 && sequenceNumber !== undefined &&
    sequenceNumber > 0n && snapshot['parent-snapshot-id'] !== undefined &&
    lastSequenceNumber !== undefined &&
    sequenceNumber <= asLong(lastSequenceNumber, 'last sequence number')
  ) {
    conflict(
      `Snapshot sequence-number ${sequenceNumber} is not after table ` +
        `last-sequence-number ${lastSequenceNumber}`,
    );
  }
}

function normalizedSnapshot(input: Snapshot<LongLike>): Snapshot {
  const {
    'snapshot-id': id,
    'timestamp-ms': timestamp,
    'parent-snapshot-id': parent,
    'sequence-number': sequence,
    'first-row-id': first,
    'added-rows': added,
    'root-manifest': rootManifest,
    'root-size-in-bytes': rootSize,
    'manifest-list': manifestList,
    manifests,
    ...supplied
  } = structuredClone(input);
  const fields = {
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
  if (rootManifest !== undefined) {
    return {
      ...fields,
      'root-manifest': rootManifest,
      'root-size-in-bytes': asLong(rootSize, 'root-size-in-bytes'),
    };
  }
  if (rootSize !== undefined) {
    throw catalogError(
      'INVALID_METADATA', 'root-size-in-bytes requires root-manifest',
    );
  }
  if (manifestList !== undefined) {
    return { ...fields, 'manifest-list': manifestList };
  }
  if (manifests !== undefined) {
    return { ...fields, manifests };
  }
  throw catalogError('INVALID_METADATA', 'Snapshot has no manifest reference');
}

export function applySnapshots(
  metadata: TableMetadata,
  update: TableUpdate,
): TableMetadata | undefined {
  switch (update.action) {
    case 'add-snapshot': {
      const snapshot = normalizedSnapshot(update.snapshot);
      const snapshotId = snapshot['snapshot-id'];
      if (metadata.snapshots?.some(
        (snapshot) => snapshot['snapshot-id'] === snapshotId,
      )) {
        conflict(`Snapshot ID already exists: ${snapshotId}`);
      }
      assertSequenceAdvances(metadata, snapshot);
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
        if (firstRowId < currentNextRowId) {
          conflict(
            `Snapshot first-row-id ${firstRowId} precedes table ` +
              `next-row-id ${currentNextRowId}`,
          );
        }
        nextRowId = asLong(
          firstRowId + addedRows,
          'next row ID',
        );
      }
      metadata.snapshots = [
        ...(metadata.snapshots ?? []),
        snapshot,
      ];
      if (snapshot['sequence-number'] !== undefined) {
        const previousSequenceNumber = metadata['last-sequence-number'];
        const nextSequenceNumber = snapshot['sequence-number'];
        metadata['last-sequence-number'] =
          previousSequenceNumber !== undefined &&
            asLong(previousSequenceNumber, 'last sequence number') >
              nextSequenceNumber
            ? asLong(previousSequenceNumber, 'last sequence number')
            : nextSequenceNumber;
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
