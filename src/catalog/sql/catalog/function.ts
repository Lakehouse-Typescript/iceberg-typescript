import { createFunctionMetadata } from '../../../function-metadata/index.js';
import type {
  CreateFunctionMetadataOptions, FunctionDefinitionInput, FunctionMetadata,
} from '../../../function-metadata/index.js';
import type { LongLike } from '../../../metadata/index.js';
import type { TableIdentifier } from '../../types.js';
import { metastoreObjectLocation } from '../locations/location.js';
import { catalogFunctionRelation } from '../constants.js';

export const functionRelation = catalogFunctionRelation;

export const initializeFunctionRelation =
  'CREATE TABLE IF NOT EXISTS ' +
  `${functionRelation}` +
  ' (\n  catalog_name VARCHAR(255) NOT NULL, table_namespace ' +
  'VARCHAR(255) NOT NULL, table_name VARCHAR(255) NOT NULL,\n  ' +
  'metadata_location TEXT NOT NULL, previous_metadata_location ' +
  'TEXT,\n  PRIMARY KEY (catalog_name, table_namespace, table_name)' +
  '\n)';

export interface LocalFunctionResponse {
  metadata: FunctionMetadata;
  metadataLocation: string;
}

export interface LocalFunctionCommitOptions {
  expectedMetadataLocation?: string;
  now?: LongLike;
}

export function createMetastoreFunctionMetadata(
  warehouse: string,
  id: TableIdentifier,
  remote: boolean,
  definitions: readonly FunctionDefinitionInput[],
  options: CreateFunctionMetadataOptions,
): FunctionMetadata & { location: string } {
  const location = metastoreObjectLocation(
    warehouse, id, remote, options.location, '.functions',
  );
  return {
    ...createFunctionMetadata(definitions, { ...options, location }), location,
  };
}
