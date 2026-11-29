import type { TableIdentifier } from '../types.js';
import type {
  EncryptedKey, FormatVersion, LongLike, PartitionSpec, PartitionStatisticsFile,
  Schema, Snapshot, SnapshotReference, SortOrder, TableStatisticsFile,
} from '../../metadata/types.js';

export type CommitRequirement =
  | { type: 'assert-create' }
  | { type: 'assert-table-uuid'; uuid: string }
  | {
      type: 'assert-ref-snapshot-id';
      ref: string;
      'snapshot-id': LongLike | null;
    }
  | { type: 'assert-last-assigned-field-id'; 'last-assigned-field-id': number }
  | { type: 'assert-current-schema-id'; 'current-schema-id': number }
  | {
      type: 'assert-last-assigned-partition-id';
      'last-assigned-partition-id': number;
    }
  | { type: 'assert-default-spec-id'; 'default-spec-id': number }
  | { type: 'assert-default-sort-order-id'; 'default-sort-order-id': number };

export type MetadataDocumentUpdate<
  Version extends FormatVersion,
  Removals extends readonly string[],
> =
  | { action: 'assign-uuid'; uuid: string }
  | { action: 'upgrade-format-version'; 'format-version': Version }
  | { action: 'add-schema'; schema: Schema }
  | { action: 'set-location'; location: string }
  | { action: 'set-properties'; updates: Record<string, string> }
  | { action: 'remove-properties'; removals: Removals };

export type TableLayoutUpdate =
  | { action: 'set-current-schema'; 'schema-id': number }
  | { action: 'remove-schemas'; 'schema-ids': readonly number[] }
  | { action: 'add-spec'; spec: PartitionSpec }
  | { action: 'set-default-spec'; 'spec-id': number }
  | { action: 'remove-partition-specs'; 'spec-ids': readonly number[] }
  | { action: 'add-sort-order'; 'sort-order': SortOrder }
  | { action: 'set-default-sort-order'; 'sort-order-id': number };

export type SnapshotUpdate =
  | ({ action: 'set-snapshot-ref'; 'ref-name': string } &
      SnapshotReference<LongLike>)
  | { action: 'remove-snapshot-ref'; 'ref-name': string }
  | { action: 'add-snapshot'; snapshot: Snapshot<LongLike> }
  | { action: 'remove-snapshots'; 'snapshot-ids': LongLike[] };

export type StatisticsUpdate =
  | { action: 'set-statistics'; statistics: TableStatisticsFile }
  | { action: 'remove-statistics'; 'snapshot-id': LongLike }
  | {
      action: 'set-partition-statistics';
      'partition-statistics': PartitionStatisticsFile;
    }
  | { action: 'remove-partition-statistics'; 'snapshot-id': LongLike };

export type EncryptionUpdate =
  | { action: 'add-encryption-key'; 'encryption-key': EncryptedKey }
  | { action: 'remove-encryption-key'; 'key-id': string };

export type TableUpdate =
  | MetadataDocumentUpdate<FormatVersion, string[]>
  | TableLayoutUpdate
  | SnapshotUpdate
  | StatisticsUpdate
  | EncryptionUpdate;

export interface TableCommit {
  identifier: TableIdentifier;
  requirements: readonly CommitRequirement[];
  updates: readonly TableUpdate[];
  expectedMetadataLocation?: string;
}
