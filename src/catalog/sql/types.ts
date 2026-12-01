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

export interface MetastoreCreateTableOptions extends CreateMetadataOptions {
  location?: string | URL;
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
