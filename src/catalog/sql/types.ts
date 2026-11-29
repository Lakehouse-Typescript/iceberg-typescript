import type { ViewMetadata } from '../view.js';
import type { CreateMetadataOptions } from '../../metadata/index.js';

export interface MetastoreCreateTableOptions extends CreateMetadataOptions {
  location?: string | URL;
}

export interface MetastoreViewResponse {
  metadata: ViewMetadata;
  metadataLocation: string;
}

export interface MetastoreViewCommitOptions {
  expectedMetadataLocation?: string;
}
