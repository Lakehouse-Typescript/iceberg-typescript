import { catalogError, hasErrorCode } from '../../../errors.js';
import type {
  DeepReadonly, TableMetadata,
} from '../../../../metadata/types.js';
import type { Namespace, TableIdentifier } from '../../../types.js';
import { metricsRequest } from '../../../rest/metrics.js';
import { runIdempotentMutation } from '../transport/idempotency.js';
import { catalogHandlesGrantMutations } from '../transport/grants.js';
import {
  authorizeRestRequest,
  jsonResponse,
  noContent,
  readJson,
} from '../transport/protocol.js';
import {
  loadTableReadRestrictions,
  loadVendedCredentials,
  tableJsonResponse,
} from './response.js';
import { authorizeStorageAccess } from '../storage/access.js';
import type {
  RestActionState,
  RestServerContext,
  RestTableAccessContext,
} from '../../types.js';

type NamespaceAccess = {
  namespace?: Namespace;
  identifier?: TableIdentifier;
};

type Authorize = (
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource?: NamespaceAccess,
) => Promise<void>;

function metadataForSnapshotMode(
  request: Request,
  metadata: DeepReadonly<TableMetadata>,
): DeepReadonly<TableMetadata> {
  const mode = new URL(request.url).searchParams.get('snapshots');
  const normalizedMode = mode?.toLowerCase();
  if (normalizedMode === undefined || normalizedMode === 'all') {
    return metadata;
  }
  if (normalizedMode !== 'refs') {
    throw catalogError(
      'INVALID_ARGUMENT', `Invalid snapshots mode: ${mode}`,
    );
  }

  const referencedIds = new Set<bigint>(
    Object.values(metadata.refs ?? {}).map((ref) => ref['snapshot-id']),
  );
  const currentSnapshotId = metadata['current-snapshot-id'];
  if (currentSnapshotId != null && currentSnapshotId !== -1n) {
    referencedIds.add(currentSnapshotId);
  }
  return {
    ...metadata,
    snapshots: (metadata.snapshots ?? []).filter((snapshot) =>
      referencedIds.has(snapshot['snapshot-id']),
    ),
  };
}

export async function headNamespace(
  context: RestServerContext,
  request: Request,
  target: Namespace,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'namespace.read', {
    namespace: target,
  });
  await context.catalog.loadNamespace(target);
  return noContent();
}

export async function headTable(
  context: RestServerContext,
  request: Request,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.read', {
    namespace: id.namespace,
    identifier: id,
  });
  await context.catalog.loadTable(id, { signal: request.signal });
  return noContent();
}

export async function loadTable(
  context: RestTableAccessContext,
  request: Request,
  id: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  await authorizeRestRequest(context, request, actionState, 'table.read', {
    namespace: id.namespace,
    identifier: id,
  });
  const table = await context.catalog.loadTable(id, {
    signal: request.signal,
  });
  return tableJsonResponse(
    context,
    request,
    actionState,
    id,
    metadataForSnapshotMode(request, table.metadata),
    table.metadataLocation,
  );
}

export async function dropTable(
  context: RestServerContext,
  request: Request,
  url: URL,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  const purgeValue = url.searchParams.get('purgeRequested') ?? 'false';
  if (purgeValue !== 'true' && purgeValue !== 'false') {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Invalid purgeRequested value',
    );
  }
  await authorize(context, request, actionState, 'table.drop', {
    namespace: id.namespace,
    identifier: id,
  });
  if (purgeValue === 'true') {
    await authorize(context, request, actionState, 'table.purge', {
      namespace: id.namespace,
      identifier: id,
    });
  }
  return runIdempotentMutation(context, actionState, async () => {
    const grantsHandledByCatalog = catalogHandlesGrantMutations(context);
    if (purgeValue === 'false' && context.options.softDelete) {
      const softDelete = context.catalog.softDeleteTabular;
      if (!softDelete) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'This catalog does not support recoverable table deletion',
        );
      }
      const expiresAt = Date.now() + context.options.softDelete.retentionMs;
      if (!Number.isSafeInteger(expiresAt)) {
        throw catalogError('INVALID_ARGUMENT', 'Invalid deletion expiry');
      }
      const table = await context.catalog.loadTable(id);
      if (!(await softDelete.call(
        context.catalog,
        id,
        'table',
        expiresAt,
        undefined,
        table.metadata.location,
        { removeResourceGrants: grantsHandledByCatalog },
      ))) {
        throw catalogError('CATALOG_NOT_FOUND', 'No such catalog table');
      }
      if (!grantsHandledByCatalog) {
        await context.options.authorize?.removeResourceGrants?.({
          type: 'table',
          identifier: id,
        });
      }
      return noContent();
    }
    if (!(await context.catalog.dropTable(id, {
      purge: purgeValue === 'true',
      removeResourceGrants: grantsHandledByCatalog,
    }))) {
      throw catalogError('CATALOG_NOT_FOUND', 'No such catalog table');
    }
    if (!grantsHandledByCatalog) {
      await context.options.authorize?.removeResourceGrants?.({
        type: 'table',
        identifier: id,
      });
    }
    return noContent();
  });
}

export async function unregisterTable(
  context: RestServerContext,
  request: Request,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.unregister', {
    namespace: id.namespace,
    identifier: id,
  });
  return runIdempotentMutation(context, actionState, async () => {
    const grantsHandledByCatalog = catalogHandlesGrantMutations(context);
    const result = await context.catalog.unregisterTable(id, {
      removeResourceGrants: grantsHandledByCatalog,
    });
    if (!grantsHandledByCatalog) {
      await context.options.authorize?.removeResourceGrants?.({
        type: 'table',
        identifier: id,
      });
    }
    return jsonResponse({
      metadata: result.metadata,
      'metadata-location': result.metadataLocation,
    });
  });
}

export async function handleMetricsReport(
  context: RestServerContext,
  request: Request,
  id: TableIdentifier,
  actionState: RestActionState,
  authorize: Authorize,
): Promise<Response> {
  await authorize(context, request, actionState, 'table.metrics.report', {
    namespace: id.namespace,
    identifier: id,
  });
  const report = metricsRequest(
    await readJson(request, context.maxRequestBytes),
  );
  await context.catalog.loadTable(id, { signal: request.signal });
  const callback = context.options.reportMetrics;
  if (!callback) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Metrics reporting is disabled',
    );
  }
  await callback({ request, identifier: id, report });
  return noContent();
}

export async function loadCredentials(
  context: RestTableAccessContext,
  request: Request,
  url: URL,
  id: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  const access = await authorizeStorageAccess(
    context, request, actionState, id,
  );
  let metadata: DeepReadonly<TableMetadata>;
  try {
    metadata = (await context.catalog.loadTable(id, {
      signal: request.signal,
    })).metadata;
  } catch (error) {
    if (
      !context.catalog.loadStagedTableMetadata ||
      !hasErrorCode(error, 'CATALOG_NOT_FOUND')
    ) {
      throw error;
    }
    const staged = await context.catalog.loadStagedTableMetadata(id, {
      signal: request.signal,
    });
    if (!staged) {
      throw error;
    }
    metadata = staged;
  }
  const planId = url.searchParams.get('planId');
  const readRestrictions = await loadTableReadRestrictions(
    context, request, id, metadata,
  );
  const credentials = await loadVendedCredentials(
    context,
    request,
    actionState,
    id,
    metadata,
    planId ?? undefined,
    access,
    readRestrictions,
  );
  return jsonResponse({ 'storage-credentials': credentials });
}
