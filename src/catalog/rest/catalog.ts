import { isDeepStrictEqual } from 'node:util';
import { catalogError } from '../errors.js';
import { object } from '../../metadata/index.js';
import { oauth2Properties, RestOAuth2Session } from './oauth2-session.js';
import { legacyOAuth2TokenPath } from './oauth2-settings.js';
import type { GlueRequestSigner } from './providers/glue.js';
import { restEndpoint, restStringMap } from './transport/transport.js';
import type { RestCatalogOptions } from './types.js';
import { CatalogStatistics } from './catalog/statistics.js';
import type { Catalog, SupportsNamespaces, ViewCatalog } from '../api.js';
import type { RestTable } from './table.js';

export type { CatalogListOptions, Namespace, TableIdentifier }
  from '../types.js';
export { RestCatalogError, RestCommitUnknownError } from './errors.js';
export type {
  CommitRequirement,
  FunctionIdentifier,
  RestCatalogOptions,
  RestChangelogScanOptions,
  RestConstraintUpdateAdapter,
  RestCreateTable,
  RestFileIOContext,
  RestFunctionResponse,
  RestLoadCredentialsOptions,
  RestLoadOptions,
  RestLocationUpdateOptions,
  RestNamespacePropertyResult,
  RestNamespacePropertyUpdate,
  RestMetadataLocationGuard,
  RestRegisterTableOptions,
  RestSignerOptions,
  RestSnapshotExpirationOptions,
  RestTableCommitOptions,
  RestTableLoadOptions,
  RestTableResponse,
  RestUnregisterTableResult,
  StorageCredential,
  TableCommit,
  TableUpdate,
} from './types.js';

export const catalogRequestSigner = Symbol('Iceberg REST request signer');

export type SignedRestCatalogOptions = RestCatalogOptions & {
  [catalogRequestSigner]?: GlueRequestSigner;
};

export type RestCatalogConnectOptions = SignedRestCatalogOptions & {
  signal?: AbortSignal | undefined;
};

function bootstrapOAuth(
  explicit: RestCatalogOptions['oauth2'],
  token: RestCatalogOptions['token'],
  properties: Readonly<Record<string, string>>,
) {
  if (token === undefined) {
    return explicit ?? oauth2Properties(properties);
  }
  if (explicit) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Choose a REST bearer token or OAuth2 configuration',
    );
  }
}

function catalogAuthSettings(
  base: URL,
  properties: Readonly<Record<string, string>>,
  config: Record<string, unknown>,
) {
  const effective = {
    ...restStringMap(config.defaults, 'catalog defaults'),
    ...properties,
    ...restStringMap(config.overrides, 'catalog overrides'),
  };
  const key = 'oauth2-server-uri';
  const endpoint = effective[key];
  if (effective.credential && endpoint !== undefined) {
    const configured = properties[key] ?? legacyOAuth2TokenPath;
    if (new URL(endpoint, base).origin !== new URL(configured, base).origin) {
      effective[key] = configured;
    }
  }
  return { oauth: oauth2Properties(effective), token: effective.token };
}

/** Catalog client for Iceberg REST catalog endpoints. */
export class RestCatalog extends CatalogStatistics
  implements Catalog<RestTable>, SupportsNamespaces, ViewCatalog
{
  get supportsTableRegistration(): boolean {
    return this.supportsEndpoint(
      'POST', '/namespaces/{namespace}/register', true,
    );
  }

  get supportsTableUnregistration(): boolean {
    return this.supportsEndpoint('POST',
      '/namespaces/{namespace}/tables/{table}/unregister', false);
  }

  private constructor(
    base: URL,
    options: RestCatalogOptions,
    config: Record<string, unknown>,
    oauth2?: RestOAuth2Session,
    signer?: GlueRequestSigner,
  ) {
    super(base, options, config, oauth2, signer);
  }

  static async connect(
    input: string | URL,
    options: RestCatalogConnectOptions = {},
  ): Promise<RestCatalog> {
    const base = restEndpoint(input);
    const {
      [catalogRequestSigner]: sign, oauth2: explicit, signal, ...rest
    }: RestCatalogConnectOptions = options;
    const properties = { ...options.properties };
    const oauth = bootstrapOAuth(explicit, options.token, properties);
    const token = options.token ?? (oauth ? undefined : properties.token);
    if (
      sign &&
      (oauth ||
        token !== undefined ||
        new Headers(options.headers).has('authorization'))
    ) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'AWS Glue SigV4 authentication requires AWS credentials',
      );
    }
    const session =
      oauth &&
      new RestOAuth2Session(base, oauth, options.fetch, options.timeoutMs);
    const settings = {
      ...rest,
      ...(token !== undefined && { token }),
    };
    const bootstrap = new RestCatalog(
      base,
      { ...settings, properties: {} },
      {},
      session,
      sign,
    );
    const { body } = await bootstrap.transport.request(
      'GET',
      'v1/config',
      { warehouse: options.warehouse ?? options.properties?.warehouse },
      undefined,
      signal === undefined ? {} : { signal },
    );
    const config = object(body, 'catalog config');
    const auth = !explicit && !sign && options.token === undefined
      ? catalogAuthSettings(base, properties, config) : undefined;
    const finalOAuth = explicit ?? auth?.oauth;
    const finalToken = options.token ?? (finalOAuth ? undefined : auth?.token);
    let finalSession = session;
    if (finalOAuth && !isDeepStrictEqual(oauth, finalOAuth)) {
      finalSession = new RestOAuth2Session(
        base, finalOAuth, options.fetch, options.timeoutMs,
      );
    }
    delete properties.credential;
    delete properties.token;
    return new RestCatalog(
      base,
      {
        ...rest,
        properties,
        ...(finalToken !== undefined && { token: finalToken }),
      },
      config,
      finalSession,
      sign,
    );
  }
}
