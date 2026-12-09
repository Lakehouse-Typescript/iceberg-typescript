import { catalogError } from '../../../errors.js';
import { validateSchema } from '../../../../metadata/schema/schema.js';
import {
  isSqlViewRepresentation,
  parseViewVersion,
  viewRepresentations,
} from '../../../view.js';
import type { ViewDefinition } from '../../../view.js';
import type {
  Namespace,
  TableIdentifier,
} from '../../../types.js';
import { applyViewCommit } from '../../../rest/apply-view-commit.js';
import type { ViewRequirement, ViewUpdate } from '../../../rest/view.js';
import { catalogCreationProperties } from '../../../rest/transport/paths.js';
import type { MetastoreViewResponse } from '../../../sql/types.js';
import type { RestActionState, RestServerContext } from '../../types.js';
import {
  authorizeRestRequest,
  identifier,
  jsonResponse,
  locationString,
  noContent,
  readJson,
  record,
  string,
  stringArray,
  stringMap,
} from '../transport/protocol.js';
import { runIdempotentMutation } from '../transport/idempotency.js';
import { catalogHandlesGrantMutations } from '../transport/grants.js';
import { listIcebergResources } from '../transport/listings.js';

interface ViewResource {
  namespace?: Namespace;
  identifier?: TableIdentifier;
}

async function authorize(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
  action: string,
  resource: ViewResource = {},
): Promise<void> {
  await authorizeRestRequest(context, request, actionState, action, resource);
}

function response(
  view: MetastoreViewResponse,
): Response {
  return jsonResponse({
    metadata: view.metadata,
    'metadata-location': locationString(view.metadataLocation),
    config: {},
  });
}

function viewDefinition(input: Record<string, unknown>): ViewDefinition {
  const schema = record(input.schema, 'view schema');
  validateSchema(schema);
  const version = record(input['view-version'], 'view version');
  if (!Array.isArray(version.representations)) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Expected view representations',
    );
  }
  const defaultCatalog = version['default-catalog'];
  if (
    defaultCatalog !== undefined &&
    defaultCatalog !== null &&
    typeof defaultCatalog !== 'string'
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Expected default catalog');
  }
  return {
    schema,
    representations: viewRepresentations(version.representations, true)
      .filter(isSqlViewRepresentation),
    defaultNamespace: stringArray(
      version['default-namespace'], 'default namespace',
    ),
    ...(defaultCatalog !== undefined && {
      defaultCatalog,
    }),
    summary: version.summary === undefined
      ? {}
      : stringMap(version.summary, 'view summary'),
    properties: input.properties === undefined
      ? {}
      : stringMap(input.properties, 'view properties'),
    ...(input.location !== undefined && {
      location: string(input.location, 'view location'),
    }),
  };
}

function viewRequirements(value: unknown): ViewRequirement[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Expected view requirements');
  }
  const requirements: unknown[] = value;
  return requirements.map((item) => {
    const requirement = record(item, 'view requirement');
    if (requirement.type !== 'assert-view-uuid') {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        `Unsupported view requirement ${String(requirement.type)}`,
      );
    }
    return {
      type: 'assert-view-uuid',
      uuid: string(requirement.uuid, 'view UUID'),
    };
  });
}

function viewUpdates(value: unknown): ViewUpdate[] {
  if (!Array.isArray(value)) {
    throw catalogError('INVALID_ARGUMENT', 'Expected view updates');
  }
  const updates: unknown[] = value;
  return updates.map((item) => {
    const update = record(item, 'view update');
    switch (update.action) {
      case 'assign-uuid':
        return {
          action: 'assign-uuid',
          uuid: string(update.uuid, 'view UUID'),
        };
      case 'upgrade-format-version':
        if (update['format-version'] !== 1) {
          throw catalogError(
            'INVALID_ARGUMENT', 'Expected view format version',
          );
        }
        return {
          action: 'upgrade-format-version',
          'format-version': 1,
        };
      case 'add-schema': {
        const schema = record(update.schema, 'view schema');
        validateSchema(schema);
        return {
          action: 'add-schema',
          schema,
        };
      }
      case 'set-location':
        return {
          action: 'set-location',
          location: string(update.location, 'view location'),
        };
      case 'set-properties':
        return {
          action: 'set-properties',
          updates: stringMap(update.updates, 'view property updates'),
        };
      case 'remove-properties':
        return {
          action: 'remove-properties',
          removals: stringArray(update.removals, 'view property removals'),
        };
      case 'add-view-version':
        return {
          action: 'add-view-version',
          'view-version': parseViewVersion(update['view-version'], {
            allowLastAddedSchemaId: true,
          }),
        };
      case 'set-current-view-version':
        if (typeof update['view-version-id'] !== 'number') {
          throw catalogError(
            'INVALID_ARGUMENT', 'Expected view version ID',
          );
        }
        return {
          action: 'set-current-view-version',
          'view-version-id': update['view-version-id'],
        };
      default:
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          `Unsupported view update ${String(update.action)}`,
        );
    }
  });
}

export async function routeViewNamespace(
  context: RestServerContext,
  request: Request,
  url: URL,
  method: string,
  namespace: Namespace,
  segments: string[],
  actionState: RestActionState,
): Promise<Response> {
  if (segments.length === 1) {
    if (method === 'GET') {
      const listViewsPage = context.catalog.listViewsPage?.bind(
        context.catalog,
      );
      return listIcebergResources<
        TableIdentifier,
        { namespace: Namespace; name: string }
      >({
        context,
        request,
        url,
        actionState,
        listAction: 'view.list',
        itemAction: 'view.read',
        parent: namespace,
        responseField: 'identifiers',
        listAll: () => context.catalog.listViews(namespace),
        listPage: listViewsPage
          ? (options) => listViewsPage(namespace, options)
          : undefined,
        itemResource: (identifier) => ({
          namespace: identifier.namespace,
          identifier,
        }),
        serialize: ({ namespace: ns, name }) => ({ namespace: ns, name }),
      });
    }
    if (method === 'POST') {
      const input = await readJson(request, context.maxRequestBytes);
      const id = { namespace, name: string(input.name, 'view name') };
      await authorize(context, request, actionState, 'view.create', {
        namespace,
        identifier: id,
      });
      return runIdempotentMutation(context, actionState, async () => {
        await context.catalog.loadNamespace(namespace);
        const definition = viewDefinition(input);
        definition.properties = catalogCreationProperties(
          context.defaults,
          'view',
          definition.properties ?? {},
        );
        return response(await context.catalog.createView(id, definition));
      });
    }
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }

  if (segments.length !== 2 || !segments[1]) {
    throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
  }
  const id = { namespace, name: segments[1] };
  if (method === 'HEAD') {
    await authorize(context, request, actionState, 'view.read', {
      namespace,
      identifier: id,
    });
    await context.catalog.loadView(id);
    return noContent();
  }
  if (method === 'GET') {
    await authorize(context, request, actionState, 'view.read', {
      namespace,
      identifier: id,
    });
    return response(await context.catalog.loadView(id));
  }
  if (method === 'POST') {
    await authorize(context, request, actionState, 'view.commit', {
      namespace,
      identifier: id,
    });
    return runIdempotentMutation(context, actionState, async () => {
      const input = await readJson(request, context.maxRequestBytes);
      const requirements = viewRequirements(input.requirements);
      const updates = viewUpdates(input.updates);
      const base = await context.catalog.loadView(id);
      const metadata = applyViewCommit(base.metadata, requirements, updates);
      if (metadata === base.metadata) {
        return response(base);
      }
      request.signal.throwIfAborted();
      const committed = await context.catalog.commitViewMetadata({
        identifier: id,
        expectedMetadataLocation: locationString(base.metadataLocation),
        metadata,
      });
      return response(committed);
    });
  }
  if (method === 'DELETE') {
    return dropView(context, request, namespace, id, actionState);
  }
  throw catalogError('CATALOG_NOT_FOUND', 'No REST endpoint');
}

async function dropView(
  context: RestServerContext,
  request: Request,
  namespace: Namespace,
  id: TableIdentifier,
  actionState: RestActionState,
): Promise<Response> {
  await authorize(context, request, actionState, 'view.drop', {
    namespace,
    identifier: id,
  });
  return runIdempotentMutation(context, actionState, async () => {
    const grantsHandledByCatalog = catalogHandlesGrantMutations(context);
    if (context.options.softDelete) {
      const softDelete = context.catalog.softDeleteTabular;
      if (!softDelete) {
        throw catalogError(
          'UNSUPPORTED_FEATURE',
          'This catalog does not support recoverable view deletion',
        );
      }
      const expiresAt = Date.now() + context.options.softDelete.retentionMs;
      if (!Number.isSafeInteger(expiresAt)) {
        throw catalogError('INVALID_ARGUMENT', 'Invalid deletion expiry');
      }
      const view = await context.catalog.loadView(id);
      if (!(await softDelete.call(
        context.catalog,
        id,
        'view',
        expiresAt,
        undefined,
        view.metadata.location,
        { removeResourceGrants: grantsHandledByCatalog },
      ))) {
        throw catalogError('CATALOG_NOT_FOUND', 'No such catalog view');
      }
      if (!grantsHandledByCatalog) {
        await context.options.authorize?.removeResourceGrants?.({
          type: 'view',
          identifier: id,
        });
      }
      return noContent();
    }
    if (!(await context.catalog.dropView(id, {
      removeResourceGrants: grantsHandledByCatalog,
    }))) {
      throw catalogError('CATALOG_NOT_FOUND', 'No such catalog view');
    }
    if (!grantsHandledByCatalog) {
      await context.options.authorize?.removeResourceGrants?.({
        type: 'view',
        identifier: id,
      });
    }
    return noContent();
  });
}

export async function registerView(
  context: RestServerContext,
  request: Request,
  namespace: Namespace,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  const id = { namespace, name: string(input.name, 'view name') };
  await authorize(context, request, actionState, 'view.create', {
    namespace,
    identifier: id,
  });
  return runIdempotentMutation(context, actionState, async () => {
    await context.catalog.loadNamespace(namespace);
    const metadataLocation = string(
      input['metadata-location'], 'metadata location',
    );
    return response(await context.catalog.registerView(id, metadataLocation));
  });
}

export async function renameView(
  context: RestServerContext,
  request: Request,
  actionState: RestActionState,
): Promise<Response> {
  const input = await readJson(request, context.maxRequestBytes);
  const from = identifier(input.source, context.separator);
  const to = identifier(input.destination, context.separator);
  await authorize(context, request, actionState, 'view.rename', {
    namespace: from.namespace,
    identifier: from,
  });
  if (
    from.name !== to.name ||
    from.namespace.length !== to.namespace.length ||
    from.namespace.some((part, index) => part !== to.namespace[index])
  ) {
    await authorize(context, request, actionState, 'view.rename', {
      namespace: to.namespace,
      identifier: to,
    });
  }
  return runIdempotentMutation(context, actionState, async () => {
    const grantsHandledByCatalog = catalogHandlesGrantMutations(context);
    await context.catalog.renameView(from, to, {
      moveResourceGrants: grantsHandledByCatalog,
    });
    if (!grantsHandledByCatalog) {
      await context.options.authorize?.renameResourceGrants?.(
        { type: 'view', identifier: from },
        { type: 'view', identifier: to },
      );
    }
    return noContent();
  });
}
