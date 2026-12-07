import type { ViewMetadata } from '../view.js';
import type {
  CreateMetadataOptions,
  TableMetadata,
} from '../../metadata/index.js';
import type { TableIdentifier } from '../types.js';

export interface MetastoreTableMetadataChange {
  identifier: TableIdentifier;
  expectedMetadataLocation?: string;
  metadata: TableMetadata;
}

export interface MetastoreTableMetadataCheck {
  /** Keep this table in the transaction's atomic metadata-pointer check. */
  identifier: TableIdentifier;
  /** Pointer observed while the transaction requirements were evaluated. */
  expectedMetadataLocation: string;
}

export type MetastoreTableMetadataTransactionEntry =
  | MetastoreTableMetadataChange
  | MetastoreTableMetadataCheck;

export interface MetastoreCreateTableOptions extends CreateMetadataOptions {
  location?: string | URL | undefined;
}

export interface MetastoreViewResponse {
  metadata: ViewMetadata;
  metadataLocation: string;
}

export interface MetastoreViewMetadataChange {
  identifier: TableIdentifier;
  expectedMetadataLocation: string;
  metadata: ViewMetadata;
}

export interface MetastoreViewCommitOptions {
  expectedMetadataLocation?: string;
}
