import type { DeepReadonly, TableMetadata } from '../../metadata/types.js';
import type { TableIdentifier } from '../types.js';
import type { StorageCredential } from '../rest/types.js';
import type { RestServerContext } from './types.js';
import { jsonResponse, tableResponse } from './rest-protocol.js';

export async function tableJsonResponse(
  context: RestServerContext,
  request: Request,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation?: string | URL,
): Promise<Response> {
  const storageCredentials = await loadVendedCredentials(
    context, request, identifier, metadata,
  );
  return jsonResponse(
    tableResponse(metadata, metadataLocation, storageCredentials),
  );
}

export async function loadVendedCredentials(
  context: RestServerContext,
  request: Request,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  planId?: string,
): Promise<readonly StorageCredential[]> {
  return await context.options.loadStorageCredentials?.({
    request,
    identifier,
    metadata,
    ...(planId !== undefined && { planId }),
  }) ?? [];
}
