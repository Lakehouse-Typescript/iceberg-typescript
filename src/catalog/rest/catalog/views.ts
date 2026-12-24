import { catalogError } from '../../errors.js';
import type {
  CatalogListOptions,
  Namespace,
  TableIdentifier,
} from '../../types.js';
import { collectCatalogItems } from '../../listing.js';
import { commitStatusPolicy } from '../../../commit/status.js';
import { object, string } from '../../../metadata/index.js';
import { metadataLocationString } from '../../../metadata/location.js';
import { restCommitUnknownError, confirmRestCommit } from '../errors.js';
import { parseRestLabels } from '../table-access.js';
import { restPathSegment, restStringMap } from '../transport/transport.js';
import type { RequestScope, RestResponse } from '../transport/transport.js';
import type { RestLoadOptions } from '../types.js';
import type {
  RestViewCommitOptions,
  RestViewDefinition,
  RestViewResponse,
  ViewCommit,
  ViewUpdate,
} from '../view.js';
import { parseViewMetadataObject, viewId, viewVersion }
  from '../../view.js';
import type { ViewMetadata } from '../../view.js';
import { CatalogPublication } from './publication.js';
import { namespaceParts } from './connection.js';

export abstract class CatalogViews extends CatalogPublication {
  async listViews(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ): Promise<TableIdentifier[]> {
    return collectCatalogItems(this.iterateViews(namespace, options));
  }

  async *iterateViews(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ): AsyncGenerator<TableIdentifier, void, unknown> {
    for await (const item of this.pages(
      this.namespace(namespace) + '/views',
      'identifiers',
      {},
      options,
    )) {
      options.signal?.throwIfAborted();
      const row = object(item, 'view identifier');
      yield {
        namespace: namespaceParts(row.namespace),
        name: string(row.name, 'view name'),
      };
    }
  }

  private parseView(
    response: RestResponse,
    expectedUuid?: string,
  ): RestViewResponse {
    const raw = object(response.body, 'view response');
    const metadata = parseViewMetadataObject(raw.metadata);
    if (
      expectedUuid !== undefined &&
      metadata['view-uuid'].toLowerCase() !== expectedUuid.toLowerCase()
    ) {
      throw catalogError(
        'COMMIT_BASE_REPLACED',
        'View UUID changed while refreshing metadata',
      );
    }
    const metadataLocation = string(
      raw['metadata-location'],
      'view metadata location',
    );
    if (!metadataLocation.trim()) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Missing view metadata location',
      );
    }
    const labels = parseRestLabels(raw.labels);
    return {
      metadata,
      metadataLocation,
      config: restStringMap(raw.config, 'view config'),
      ...(response.etag !== undefined && { etag: response.etag }),
      ...(labels !== undefined && { labels }),
    };
  }

  async loadView(
    id: TableIdentifier,
    options: RestLoadOptions & { expectedUuid?: string } = {},
  ): Promise<RestViewResponse> {
    return this.parseView(
      await this.transport.request(
        'GET',
        this.view(id),
        {},
        undefined,
        this.loadScope(options),
      ),
      options.expectedUuid,
    );
  }

  async viewExists(
    id: TableIdentifier,
    options: RestLoadOptions = {},
  ): Promise<boolean> {
    return this.objectExists('/views/{view}', this.view(id), options);
  }

  async createView(
    id: TableIdentifier,
    options: RestViewDefinition,
    { signal }: RestLoadOptions = {},
  ): Promise<RestViewResponse> {
    restPathSegment(id.name);
    const { configureViewDefinition, createViewRequest } =
      await import('../view.js');
    const settings = configureViewDefinition(options, this.properties);
    return this.writeView(
      this.namespace(id.namespace) + '/views',
      createViewRequest(id, settings),
      { errorOperation: 'create', signal },
    );
  }

  async registerView(
    id: TableIdentifier,
    metadataLocation: string | URL,
    { signal }: RestLoadOptions = {},
  ): Promise<RestViewResponse> {
    restPathSegment(id.name);
    const location = metadataLocationString(metadataLocation);
    if (!string(location, 'view metadata location').trim()) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Missing view metadata location',
      );
    }
    return this.writeView(
      this.namespace(id.namespace) + '/register-view',
      { name: id.name, 'metadata-location': location },
      { errorOperation: 'create', signal },
    );
  }

  async replaceView(
    id: TableIdentifier,
    options: RestViewDefinition,
    { signal }: RestLoadOptions = {},
  ): Promise<RestViewResponse> {
    const identifier = { namespace: [...id.namespace], name: id.name };
    const { configureViewDefinition } = await import('../view.js');
    const settings = configureViewDefinition(
      structuredClone(options),
      this.properties,
    );
    const base = await this.loadView(identifier, { signal });
    const { planViewReplacement } = await import('../view.js');
    const plan = planViewReplacement(identifier, base.metadata, settings);
    signal?.throwIfAborted();
    return this.updateView(
      identifier,
      base,
      plan.updates,
      plan.matches,
      signal,
    );
  }

  async rollbackView(
    id: TableIdentifier,
    versionId: number,
    { signal }: RestLoadOptions = {},
  ): Promise<RestViewResponse> {
    const identifier = { namespace: [...id.namespace], name: id.name };
    viewId(versionId, 'view version ID');
    const base = await this.loadView(identifier, { signal });
    viewVersion(base.metadata, { versionId });
    const matches = (metadata: ViewMetadata): boolean =>
      metadata['current-version-id'] === versionId;
    signal?.throwIfAborted();
    return this.updateView(
      identifier,
      base,
      matches(base.metadata)
        ? []
        : [
            {
              action: 'set-current-view-version',
              'view-version-id': versionId,
            },
          ],
      matches,
      signal,
    );
  }

  private async updateView(
    id: TableIdentifier,
    base: RestViewResponse,
    updates: ViewUpdate[],
    matches: (metadata: ViewMetadata) => boolean,
    signal?: AbortSignal,
  ): Promise<RestViewResponse> {
    if (!updates.length) {
      return base;
    }
    const uuid = base.metadata['view-uuid'];
    const change: ViewCommit = {
      identifier: id,
      requirements: [{ type: 'assert-view-uuid', uuid }],
      updates,
    };
    return confirmRestCommit(
      () =>
        this.writeView(
          this.view(id),
          change,
          { authConfig: base.config, signal },
          uuid,
        ),
      {
        policy: commitStatusPolicy(base.metadata),
        signal,
        refresh: (signal) => this.loadView(id, { expectedUuid: uuid, signal }),
        matches: (result) => matches(result.metadata),
        message: 'REST catalog did not confirm the requested view version',
      },
    );
  }

  async commitView(
    change: ViewCommit,
    options: RestViewCommitOptions = {},
  ): Promise<RestViewResponse> {
    const uuid = change.requirements?.find(
      (requirement) => requirement.type === 'assert-view-uuid',
    )?.uuid;
    const { wireViewCommit } = await import('../view.js');
    return this.writeView(
      this.view(change.identifier),
      wireViewCommit(change),
      options,
      uuid,
    );
  }

  private async writeView(
    path: string,
    body: unknown,
    options?: RequestScope,
    expectedUuid?: string,
  ): Promise<RestViewResponse> {
    const response = await this.commit(path, body, options);
    try {
      return this.parseView(response, expectedUuid);
    } catch (error) {
      throw restCommitUnknownError(
        'REST catalog returned an invalid view mutation response',
        error,
      );
    }
  }

  async renameView(
    source: TableIdentifier,
    destination: TableIdentifier,
    { signal }: RestLoadOptions = {},
  ): Promise<void> {
    this.view(source);
    this.view(destination);
    await this.transport.request(
      'POST',
      `v1${this.prefix}/views/rename`,
      {},
      { source, destination },
      { errorOperation: 'create', signal, commit: true },
    );
  }

  async dropView(
    id: TableIdentifier,
    { signal }: RestLoadOptions = {},
  ): Promise<boolean> {
    await this.transport.request('DELETE', this.view(id), {}, undefined, {
      errorOperation: 'catalog',
      signal,
      commit: true,
    });
    return true;
  }
}
