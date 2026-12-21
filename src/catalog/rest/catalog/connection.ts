import { catalogError } from '../../errors.js';
import type {
  CatalogListOptions,
  ListTablesOptions,
  Namespace,
  TableIdentifier,
}
  from '../../types.js';
import {
  collectCatalogItems,
  maxCatalogPageSize,
  validateCatalogListOptions,
} from '../../listing.js';
import { array, object, string } from '../../../metadata/index.js';
import { RestMetricsReporter } from '../metrics.js';
import type { RestOAuth2Session } from '../oauth2-session.js';
import type { GlueRequestSigner } from '../providers/glue.js';
import { RestCatalogError } from '../errors.js';
import { RestTableAccess } from '../table-access.js';
import type { TableRoute } from '../table-access.js';
import { isStorageSecret } from '../../../io/locations/credentials.js';
import {
  advertisesTableEndpoint,
  encodeComponent,
  idempotencyLifetimeMs,
  restEndpoint,
  restPathSegment,
  restPrefixSegment,
  restStringMap,
  RestTransport,
} from '../transport/transport.js';
import type { Query, RequestScope } from '../transport/transport.js';
import type {
  FunctionIdentifier,
  RestCatalogOptions,
  RestConstraintUpdateAdapter,
  RestMetadataLocationGuard,
  RestFunctionResponse,
  RestLoadOptions,
  RestNamespacePropertyResult,
  RestNamespacePropertyUpdate,
} from '../types.js';


const DEFAULT_SEPARATOR = '\x1f';

export function namespaceParts(value: unknown): string[] {
  return array(value, 'namespace').map((v) => string(v, 'namespace component'));
}

const metricsProperty = 'rest-metrics-reporting-enabled';

export abstract class CatalogConnection {
  readonly properties: Readonly<Record<string, string>>;
  readonly endpoints: readonly string[];
  protected readonly prefix: string;
  protected readonly separator: string;
  readonly #transport: RestTransport;
  readonly #tables: RestTableAccess;
  readonly #metrics: RestMetricsReporter;
  readonly #supportsMultiTableCommit: boolean;
  readonly #hasExplicitEndpoints: boolean;
  readonly #metadataLocationGuard: RestMetadataLocationGuard | undefined;
  readonly #constraintUpdates: RestConstraintUpdateAdapter | undefined;

  protected get transport() {
    return this.#transport;
  }

  protected get tables() {
    return this.#tables;
  }

  protected get metrics() {
    return this.#metrics;
  }

  /** Whether this catalog advertises atomic multi-table commits. */
  get supportsMultiTableCommit(): boolean {
    return this.#supportsMultiTableCommit;
  }

  protected supportsEndpoint(method: 'POST', suffix: string, assumed: boolean) {
    return !this.#hasExplicitEndpoints ? assumed
      : this.endpoints.some((endpoint) =>
        endpoint.startsWith(method + ' ') && endpoint.endsWith(suffix));
  }

  protected requireEndpoint(
    method: 'POST',
    pathSuffix: string,
    defaultSupported: boolean,
    operation: string,
  ): void {
    const supported = this.supportsEndpoint(
      method, pathSuffix, defaultSupported,
    );
    if (!supported) {
      throw catalogError(
        'UNSUPPORTED_FEATURE',
        `REST catalog does not advertise ${operation}`,
      );
    }
  }

  /** Whether the catalog can atomically guard snapshot expiration. */
  get supportsSnapshotExpiration(): boolean {
    return true;
  }

  /** Whether the catalog supports the metadata-location guard extension. */
  get supportsMetadataLocationGuard(): boolean {
    return this.#metadataLocationGuard !== undefined;
  }

  protected get metadataLocationGuard() {
    return this.#metadataLocationGuard;
  }

  protected get constraintUpdates() {
    return this.#constraintUpdates;
  }

  protected constructor(
    base: URL,
    options: RestCatalogOptions,
    config: Record<string, unknown> = {},
    oauth2?: RestOAuth2Session,
    signGlueRequest?: GlueRequestSigner,
  ) {
    const properties = {
      ...restStringMap(config.defaults, 'catalog defaults'),
      ...options.properties,
      ...restStringMap(config.overrides, 'catalog overrides'),
    };
    delete properties.credential;
    delete properties.token;
    this.properties = Object.freeze(Object.fromEntries(
      Object.entries(properties).filter(([key]) => !isStorageSecret(key)),
    ));
    this.#metadataLocationGuard = options.metadataLocationGuard;
    this.#constraintUpdates = options.constraintUpdates;
    this.endpoints = Object.freeze(
      array(config.endpoints ?? [], 'catalog endpoints').map((item) =>
        string(item, 'endpoint'),
      ),
    );
    this.#hasExplicitEndpoints = config.endpoints !== undefined;
    this.#supportsMultiTableCommit =
      !this.#hasExplicitEndpoints ||
      this.endpoints.some(
        (endpoint) =>
          endpoint.startsWith('POST ') &&
          endpoint.endsWith('/transactions/commit'),
      );
    const automaticMetrics =
      options.properties?.[metricsProperty] === 'true' &&
      properties[metricsProperty] === 'true' &&
      (!this.#hasExplicitEndpoints ||
        advertisesTableEndpoint(this.endpoints, 'POST', 'metrics'));
    const endpoint = properties.uri ? restEndpoint(properties.uri) : base;
    if (endpoint.origin !== base.origin) {
      throw catalogError(
        'INVALID_RESPONSE',
        'REST catalog config changed the configured origin',
      );
    }
    const prefix = properties.prefix?.replace(/^\/+|\/+$/g, '');
    this.prefix = prefix
      ? '/' + prefix.split('/').map(restPrefixSegment).join('/')
      : '';
    this.separator = properties['namespace-separator']
      ? decodeURIComponent(properties['namespace-separator'])
      : DEFAULT_SEPARATOR;
    this.#transport = new RestTransport(
      endpoint,
      options,
      idempotencyLifetimeMs(config['idempotency-key-lifetime']),
      oauth2,
      signGlueRequest,
    );
    this.#tables = new RestTableAccess(
      this.#transport,
      endpoint,
      options,
      Object.freeze(properties),
    );
    this.#metrics = new RestMetricsReporter(
      this.#transport,
      this.#tables,
      (id) => this.tableRoute(id),
      automaticMetrics,
    );
  }

  private namespaces(): string {
    return `v1${this.prefix}/namespaces`;
  }

  private encodedNamespace(namespace: Namespace): string {
    if (
      !namespace.length ||
      namespace.some((part) => part.includes(this.separator))
    ) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid namespace');
    }
    return namespace.map(restPathSegment).join(encodeComponent(this.separator));
  }

  protected namespace(namespace: Namespace): string {
    return this.namespaces() + '/' + this.encodedNamespace(namespace);
  }

  protected table(id: TableIdentifier): string {
    return this.namespace(id.namespace) + '/tables/' + restPathSegment(id.name);
  }

  protected view(id: TableIdentifier): string {
    return this.namespace(id.namespace) + '/views/' + restPathSegment(id.name);
  }

  protected tableRoute(id: TableIdentifier): TableRoute {
    return { path: this.table(id), name: [...id.namespace, id.name].join('.') };
  }

  protected loadScope(options: RestLoadOptions): RequestScope {
    const separator = encodeComponent(this.separator);
    const referencedBy = options.referencedBy
      ?.map((view) => {
        if (view.name.includes(this.separator)) {
          throw catalogError(
            'INVALID_ARGUMENT',
            'Invalid referencing view name',
          );
        }
        return (
          this.encodedNamespace(view.namespace) +
          separator +
          restPathSegment(view.name)
        );
      })
      .join(',');
    return { errorOperation: 'catalog', signal: options.signal, referencedBy };
  }

  protected async *pages(
    path: string,
    field: string,
    query: Query,
    options: CatalogListOptions = {},
  ): AsyncGenerator<unknown, void, unknown> {
    const configured = this.properties['rest-page-size'];
    const listing = validateCatalogListOptions(
      options,
      configured === undefined ? undefined : Number(configured),
    );
    if (listing.limit === 0) {
      return;
    }
    const seen = new Set(['']);
    let token: string | undefined = '';
    let count = 0;
    do {
      listing.signal?.throwIfAborted();
      const remaining = listing.limit - count;
      let pageSize: number | undefined;
      if (listing.pageSize === undefined) {
        pageSize = listing.limit === Infinity
          ? undefined
          : Math.min(maxCatalogPageSize, remaining);
      } else {
        pageSize = listing.limit === Infinity
          ? listing.pageSize
          : Math.min(listing.pageSize, remaining);
      }
      const { body } = await this.#transport.request(
        'GET',
        path,
        {
          ...query,
          pageToken: token,
          pageSize: pageSize === undefined ? undefined : String(pageSize),
        },
        undefined,
        { errorOperation: 'catalog', signal: listing.signal },
      );
      const page = object(body, 'REST page');
      token =
        page['next-page-token'] == null
          ? undefined
          : string(page['next-page-token'], 'next page token');
      if (token !== undefined) {
        if (seen.has(token)) {
          throw catalogError(
            'INVALID_RESPONSE',
            'REST catalog repeated a page token',
          );
        }
        seen.add(token);
      }
      if (Object.hasOwn(page, field)) {
        for (const value of array(page[field], field)) {
          listing.signal?.throwIfAborted();
          if (count === listing.limit) {
            return;
          }
          count++;
          yield value;
          if (count === listing.limit) {
            return;
          }
        }
      }
    } while (token !== undefined);
  }

  async listNamespaces(
    parent: Namespace = [],
    options: CatalogListOptions = {},
  ): Promise<Namespace[]> {
    return collectCatalogItems(this.iterateNamespaces(parent, options));
  }

  async *iterateNamespaces(
    parent: Namespace = [],
    options: CatalogListOptions = {},
  ): AsyncGenerator<Namespace, void, unknown> {
    const query = parent.length ? { parent: parent.join(this.separator) } : {};
    for await (const item of this.pages(
      this.namespaces(),
      'namespaces',
      query,
      options,
    )) {
      yield namespaceParts(item);
    }
  }

  async listTables(
    namespace: Namespace,
    options: ListTablesOptions = {},
  ): Promise<TableIdentifier[]> {
    return collectCatalogItems(this.iterateTables(namespace, options));
  }

  async *iterateTables(
    namespace: Namespace,
    options: ListTablesOptions = {},
  ): AsyncGenerator<TableIdentifier, void, unknown> {
    for await (const item of this.pages(
      this.namespace(namespace) + '/tables',
      'identifiers',
      {},
      options,
    )) {
      options.signal?.throwIfAborted();
      const row = object(item, 'table identifier');
      yield {
        namespace: namespaceParts(row.namespace),
        name: string(row.name, 'table name'),
      };
    }
  }

  async createNamespace(
    namespace: Namespace,
    properties: Record<string, string> = {},
    { signal }: RestLoadOptions = {},
  ): Promise<void> {
    this.encodedNamespace(namespace);
    signal?.throwIfAborted();
    const { body } = await this.#transport.request(
      'POST',
      this.namespaces(),
      {},
      { namespace, properties },
      { errorOperation: 'create', signal, commit: true },
    );
    restStringMap(
      object(body, 'create namespace response').properties,
      'namespace properties',
    );
  }

  async loadNamespace(
    namespace: Namespace,
    options: RestLoadOptions = {},
  ): Promise<Record<string, string>> {
    const { body } = await this.#transport.request(
      'GET',
      this.namespace(namespace),
      {},
      undefined,
      this.loadScope(options),
    );
    return restStringMap(
      object(body, 'load namespace response').properties,
      'namespace properties',
    );
  }

  protected objectExists(
    endpointSuffix: string,
    path: string,
    options: RestLoadOptions = {},
  ): Promise<boolean> {
    const head = this.endpoints.some(
      (endpoint) => endpoint.startsWith('HEAD ') &&
        endpoint.endsWith(endpointSuffix),
    );
    return this.exists(head ? 'HEAD' : 'GET', path, options);
  }

  protected async exists(
    method: 'HEAD' | 'GET',
    path: string,
    options: RestLoadOptions,
  ): Promise<boolean> {
    try {
      await this.#transport.request(
        method, path, {}, undefined, this.loadScope(options),
      );
      return true;
    } catch (error) {
      if (error instanceof RestCatalogError && error.status === 404) {
        return false;
      }
      throw error;
    }
  }

  async namespaceExists(namespace: Namespace): Promise<boolean> {
    return this.objectExists(
      '/namespaces/{namespace}', this.namespace(namespace),
    );
  }

  async updateNamespaceProperties(
    namespace: Namespace,
    change: RestNamespacePropertyUpdate,
    { signal }: RestLoadOptions = {},
  ): Promise<RestNamespacePropertyResult> {
    const removals =
      change.removals === undefined ? undefined : [...new Set(change.removals)];
    const { body } = await this.#transport.request(
      'POST',
      this.namespace(namespace) + '/properties',
      {},
      { updates: change.updates, removals },
      { errorOperation: 'catalog', signal, commit: true },
    );
    const result = object(body, 'namespace property update response');
    const keys = (value: unknown, label: string) =>
      array(value, label).map((value) =>
        string(value, 'namespace property key'),
      );
    return {
      updated: keys(result.updated, 'updated namespace properties'),
      removed: keys(result.removed, 'removed namespace properties'),
      missing: keys(result.missing ?? [], 'missing namespace properties'),
    };
  }

  async dropNamespace(
    namespace: Namespace,
    { signal }: RestLoadOptions = {},
  ): Promise<boolean> {
    await this.#transport.request(
      'DELETE',
      this.namespace(namespace),
      {},
      undefined,
      {
        errorOperation: 'drop-namespace', signal, commit: true,
      },
    );
    return true;
  }

  async listFunctions(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ): Promise<FunctionIdentifier[]> {
    return collectCatalogItems(this.iterateFunctions(namespace, options));
  }

  async *iterateFunctions(
    namespace: Namespace,
    options: CatalogListOptions = {},
  ): AsyncGenerator<FunctionIdentifier, void, unknown> {
    const path = this.namespace(namespace) + '/functions';
    for await (const item of this.pages(
      path, 'identifiers', {}, options,
    )) {
      options.signal?.throwIfAborted();
      const components = array(item, 'function identifier').map((part) =>
        string(part, 'function identifier component'),
      );
      if (components.length < 2) {
        throw catalogError(
          'INVALID_RESPONSE',
          'A function identifier requires a namespace and name',
        );
      }
      const name = components.pop();
      if (name === undefined) {
        throw catalogError(
          'INVALID_RESPONSE',
          'A function identifier requires a name',
        );
      }
      this.encodedNamespace(components);
      restPathSegment(name);
      yield { namespace: components, name };
    }
  }

  async loadFunction(
    id: FunctionIdentifier,
    options: Pick<RestLoadOptions, 'signal'> = {},
  ): Promise<RestFunctionResponse> {
    const path =
      this.namespace(id.namespace) + '/functions/' + restPathSegment(id.name);
    const { body } = await this.#transport.request('GET', path, {}, undefined, {
      errorOperation: 'catalog',
      signal: options.signal,
    });
    const raw = object(body, 'function response');
    const { parseFunctionMetadataObject } =
      await import('../../../function-metadata/index.js');
    return {
      metadata: parseFunctionMetadataObject(raw.metadata),
      ...(raw['metadata-location'] !== undefined && {
        metadataLocation: string(
          raw['metadata-location'],
          'function metadata location',
        ),
      }),
    };
  }
}
