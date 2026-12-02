import { catalogError, IcebergError, missingDependency } from '../errors.js';
import {
  azureEndpoint,
  azureServiceHost,
} from '../../io/azure/file-io.js';
import {
  isOneLakeStorageHost,
  parseAzureLocation,
} from '../../io/azure/location.js';
import type { StorageCredential } from '../rest/types.js';
import type { IcebergRestStorageCredentialContext } from './types.js';

export type AzureStorageCredentialAccess = 'read-only' | 'read-write';

export type AzureStorageCredentialSetting<Value> = Value | ((
  context: IcebergRestStorageCredentialContext,
) => Value | Promise<Value>);

export type AzureStorageTokenCredential =
  import('@azure/identity').TokenCredential;

export interface AzureStorageCredentialVendorOptions {
  /** Defaults to Azure DefaultAzureCredential. */
  tokenCredential?: AzureStorageCredentialSetting<AzureStorageTokenCredential>;
  /** Defaults to the service endpoint for the account in the table location. */
  endpoint?: AzureStorageCredentialSetting<string | URL>;
  /** Defaults to one hour. OneLake applies its one-hour cap with clock skew. */
  durationSeconds?: number;
  /** Defaults to `read-write` so catalog clients can write table data. */
  access?: AzureStorageCredentialSetting<AzureStorageCredentialAccess>;
  /**
   * Azure locations covered by the SAS tokens. Defaults to the table's
   * metadata location. Include one directory root per storage account and
   * list any nested artifact paths beneath that root.
   */
  locations?: (
    context: IcebergRestStorageCredentialContext,
  ) => readonly string[] | Promise<readonly string[]>;
}

export type AzureStorageCredentialVendor = (
  context: IcebergRestStorageCredentialContext,
) => Promise<readonly StorageCredential[]>;

type AzureBlobSdk = typeof import('@azure/storage-blob');
type AzureDataLakeSdk = typeof import('@azure/storage-file-datalake');
type AzureIdentitySdk = typeof import('@azure/identity');
type AzureTokenCredential = import('@azure/identity').TokenCredential;

interface AzureScope {
  account: string;
  container: string;
  host: string;
  oneLake: boolean;
  name: string;
  prefix: string;
  scheme: string;
  uriHost: string;
}

const defaultDurationSeconds = 3600;
const maxDurationSeconds = 604500;
const maxOneLakeDurationSeconds = 3600;
const keyTimeSkewMs = 5 * 60 * 1000;
let azureBlobSdk: Promise<AzureBlobSdk> | undefined;
let azureDataLakeSdk: Promise<AzureDataLakeSdk> | undefined;
let azureIdentitySdk: Promise<AzureIdentitySdk> | undefined;

async function loadAzureBlobSdk(): Promise<AzureBlobSdk> {
  azureBlobSdk ??= import('@azure/storage-blob').catch((error: unknown) => {
    throw missingDependency(error, '@azure/storage-blob');
  });
  return await azureBlobSdk;
}

async function loadAzureDataLakeSdk(): Promise<AzureDataLakeSdk> {
  azureDataLakeSdk ??= import('@azure/storage-file-datalake').catch(
    (error: unknown) => {
      throw missingDependency(error, '@azure/storage-file-datalake');
    },
  );
  return await azureDataLakeSdk;
}

async function loadAzureIdentitySdk(): Promise<AzureIdentitySdk> {
  azureIdentitySdk ??= import('@azure/identity').catch((error: unknown) => {
    throw missingDependency(error, '@azure/identity');
  });
  return await azureIdentitySdk;
}

function isSettingResolver<Value>(
  value: unknown,
): value is (
  context: IcebergRestStorageCredentialContext,
) => Value | Promise<Value> {
  return typeof value === 'function';
}

async function setting<Value>(
  value: AzureStorageCredentialSetting<Value>,
  context: IcebergRestStorageCredentialContext,
): Promise<Value> {
  return isSettingResolver<Value>(value) ? await value(context) : value;
}

function azureScope(location: string): AzureScope {
  const uriParts =
    /^(abfss?|wasbs?):\/\/([^@/]+)@([^/]+)\/(.*)$/iu.exec(location);
  const path = parseAzureLocation(location);
  if (
    !uriParts ||
    !path ||
    /[?#\0\r\n]/u.test(location)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Azure credential vending needs an Azure Storage table location',
    );
  }
  const name = path.name.replace(/\/+$/u, '');
  const dataItemName = name.split('/')[0];
  if (
    !name ||
    name.split('/').some((part) => !part || part === '.' || part === '..')
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Azure credential vending needs a table directory within a container',
    );
  }
  if (
    isOneLakeStorageHost(path.host) &&
    (!dataItemName || !/^.+\.[A-Za-z][A-Za-z0-9]*$/u.test(dataItemName))
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'OneLake credential vending needs a path inside a data item',
    );
  }
  const scheme = uriParts[1];
  const container = uriParts[2];
  const host = uriParts[3];
  if (!scheme || !container || !host) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Azure credential vending needs a valid table location',
    );
  }
  return {
    account: path.account,
    container: path.container,
    host: path.host,
    oneLake: isOneLakeStorageHost(path.host),
    name,
    prefix: `${scheme}://${container}@${host}/${name}/`,
    scheme,
    uriHost: path.host,
  };
}

function uniqueScopes(locations: readonly string[]): AzureScope[] {
  if (
    !isStringArray(locations) ||
    locations.length === 0
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'At least one Azure table location is required',
    );
  }
  const scopes = new Map<string, AzureScope>();
  for (const location of locations) {
    const scope = azureScope(location);
    scopes.set(scope.prefix, scope);
  }
  const byAccount = new Map<string, AzureScope[]>();
  for (const scope of scopes.values()) {
    const accountScopes = byAccount.get(scope.account) ?? [];
    accountScopes.push(scope);
    byAccount.set(scope.account, accountScopes);
  }
  return [...byAccount.values()].map((accountScopes) => {
    const roots = accountScopes.filter((candidate) =>
      accountScopes.every((scope) =>
        candidate.scheme === scope.scheme &&
        candidate.uriHost === scope.uriHost &&
        candidate.container === scope.container &&
        (scope.name === candidate.name ||
          scope.name.startsWith(candidate.name + '/'))
      )
    );
    if (roots.length === 0) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Azure credential locations need one declared directory root per ' +
          'storage account',
      );
    }
    const root = roots.sort((left, right) =>
      right.name.length - left.name.length
    ).at(0);
    if (!root) {
      throw catalogError(
        'INVALID_ARGUMENT',
        'Azure credential locations need one declared directory root per ' +
          'storage account',
      );
    }
    return root;
  });
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every(
    (item: unknown) => typeof item === 'string',
  );
}

function requestedByClient(request: Request): boolean {
  const mechanisms = request.headers.get('x-iceberg-access-delegation');
  return mechanisms?.split(',').some(
    (mechanism) => mechanism.trim().toLowerCase() === 'vended-credentials',
  ) ?? false;
}

function credentialRefreshRequest(request: Request): boolean {
  return new URL(request.url).pathname.replace(/\/+$/u, '').endsWith(
    '/credentials',
  );
}

function validateDuration(durationSeconds: number): number {
  if (
    !Number.isSafeInteger(durationSeconds) ||
    durationSeconds < 60 ||
    durationSeconds > maxDurationSeconds
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid Azure credential duration',
    );
  }
  return durationSeconds;
}

async function issueOneLakeSas(
  scope: AzureScope,
  endpoint: URL,
  credential: AzureTokenCredential,
  startsOn: Date,
  expiresOn: Date,
  access: AzureStorageCredentialAccess,
  signal: AbortSignal,
): Promise<string> {
  const {
    DataLakeServiceClient,
    DirectorySASPermissions,
    generateDataLakeSASQueryParameters,
    SASProtocol,
  } = await loadAzureDataLakeSdk();
  const service = new DataLakeServiceClient(endpoint.href, credential);
  const delegationKey = await service.getUserDelegationKey(
    startsOn,
    expiresOn,
    { abortSignal: signal },
  );
  signal.throwIfAborted();
  const permissions = DirectorySASPermissions.parse(
    access === 'read-only' ? 'rl' : 'racwdlme',
  );
  return generateDataLakeSASQueryParameters({
    fileSystemName: scope.container,
    pathName: scope.name,
    isDirectory: true,
    directoryDepth: scope.name.split('/').length,
    permissions,
    startsOn,
    expiresOn,
    protocol: SASProtocol.Https,
    version: '2020-02-10',
  }, delegationKey, scope.account).toString();
}

async function issueAzureBlobSas(
  scope: AzureScope,
  endpoint: URL,
  credential: AzureTokenCredential,
  startsOn: Date,
  expiresOn: Date,
  access: AzureStorageCredentialAccess,
  signal: AbortSignal,
): Promise<string> {
  const {
    BlobServiceClient,
    BlobSASPermissions,
    generateBlobSASQueryParameters,
    SASProtocol,
  } = await loadAzureBlobSdk();
  const service = new BlobServiceClient(endpoint.href, credential);
  const delegationKey = await service.getUserDelegationKey(
    startsOn,
    expiresOn,
    { abortSignal: signal },
  );
  signal.throwIfAborted();
  const permissions = BlobSASPermissions.parse(
    access === 'read-only' ? 're' : 'racwdme',
  );
  return generateBlobSASQueryParameters({
    containerName: scope.container,
    blobName: scope.name,
    isDirectory: true,
    permissions,
    startsOn,
    expiresOn,
    protocol: SASProtocol.Https,
    version: '2020-02-10',
  }, delegationKey, scope.account).toString();
}

async function issueCredentials(
  options: AzureStorageCredentialVendorOptions,
  context: IcebergRestStorageCredentialContext,
  getDefaultCredential: () => Promise<AzureTokenCredential>,
  durationSeconds: number,
): Promise<readonly StorageCredential[]> {
  const requestedAccess = options.access === undefined
    ? 'read-write'
    : await setting(options.access, context);
  if (
    requestedAccess !== 'read-only' && requestedAccess !== 'read-write'
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid Azure credential access',
    );
  }
  const access = context.access === 'read-only'
    ? 'read-only'
    : requestedAccess;
  const locations = options.locations === undefined
    ? [context.metadata.location]
    : await options.locations(context);
  const scopes = uniqueScopes(locations);
  if (
    scopes.some((scope) => scope.oneLake) &&
    durationSeconds > maxOneLakeDurationSeconds
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'OneLake credentials cannot exceed a one-hour lifetime',
    );
  }
  const credential = options.tokenCredential === undefined
    ? await getDefaultCredential()
    : await setting(options.tokenCredential, context);
  const now = Date.now();
  const startsOn = new Date(now - keyTimeSkewMs);
  const output: StorageCredential[] = [];

  try {
    for (const scope of scopes) {
      const expiresOn = new Date(
        now + Math.min(
          durationSeconds,
          scope.oneLake
            ? maxOneLakeDurationSeconds - keyTimeSkewMs / 1000
            : durationSeconds,
        ) * 1000,
      );
      const endpointValue = options.endpoint === undefined
        ? `https://${azureServiceHost(
          scope.host, scope.oneLake ? 'dfs' : 'blob',
        )}`
        : await setting(options.endpoint, context);
      const endpoint = azureEndpoint(endpointValue);
      if (endpoint.protocol !== 'https:') {
        throw catalogError(
          'INVALID_ARGUMENT', 'Azure credential endpoint must use HTTPS',
        );
      }
      const token = scope.oneLake
        ? await issueOneLakeSas(
          scope,
          endpoint,
          credential,
          startsOn,
          expiresOn,
          access,
          context.request.signal,
        )
        : await issueAzureBlobSas(
          scope,
          endpoint,
          credential,
          startsOn,
          expiresOn,
          access,
          context.request.signal,
        );
      const config: Record<string, string> = {};
      for (const qualifier of new Set([scope.account, scope.host])) {
        config[`adls.sas-token.${qualifier}`] = token;
        config[`adls.sas-token-expires-at-ms.${qualifier}`] =
          String(expiresOn.getTime());
      }
      output.push({
        prefix: scope.prefix,
        config,
      });
    }
  } catch (cause) {
    if (context.request.signal.aborted) {
      throw cause;
    }
    if (cause instanceof IcebergError) {
      throw cause;
    }
    throw catalogError(
      'SERVICE_UNAVAILABLE',
      'Azure Storage could not issue table storage credentials',
      { cause },
    );
  }
  return output;
}

/**
 * Create a credential loader that issues user delegation SAS tokens scoped to
 * the table's Azure directories. Azure RBAC or ACL permissions for the server
 * identity are intersected with each token's selected permissions.
 */
export function createAzureStorageCredentialVendor(
  options: AzureStorageCredentialVendorOptions = {},
): AzureStorageCredentialVendor {
  if (!options || typeof options !== 'object') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid Azure credential vendor options',
    );
  }
  const durationSeconds = validateDuration(
    options.durationSeconds ?? defaultDurationSeconds,
  );
  let defaultCredential: Promise<AzureTokenCredential> | undefined;
  const getDefaultCredential = () => {
    defaultCredential ??= loadAzureIdentitySdk().then(
      ({ DefaultAzureCredential }) => new DefaultAzureCredential(),
    );
    return defaultCredential;
  };

  return async (context) => {
    context.request.signal.throwIfAborted();
    if (
      !requestedByClient(context.request) &&
      !credentialRefreshRequest(context.request)
    ) {
      return [];
    }
    return await issueCredentials(
      options, context, getDefaultCredential, durationSeconds,
    );
  };
}
