import { catalogError, IcebergError, missingDependency } from '../errors.js';
import { gcsLocation } from '../../io/gcs/location.js';
import type { StorageCredential } from '../rest/types.js';
import type { IcebergRestStorageCredentialContext } from './types.js';

export type GcsStorageCredentialAccess = 'read-only' | 'read-write';

export type GcsStorageCredentialSetting<Value> = Value | ((
  context: IcebergRestStorageCredentialContext,
) => Value | Promise<Value>);

export type GcsSourceAuthClient =
  import('google-auth-library').AuthClient;

export interface GcsStorageCredentialVendorOptions {
  /** Use an existing Google auth client instead of Application Default
   * Credentials. */
  authClient?: GcsStorageCredentialSetting<GcsSourceAuthClient>;
  /** Defaults to `read-write` so catalog clients can write table data. */
  access?: GcsStorageCredentialSetting<GcsStorageCredentialAccess>;
  /**
   * GCS locations covered by the access boundary. Defaults to the table's
   * metadata location. Return every table location when files use other paths.
   */
  locations?: (
    context: IcebergRestStorageCredentialContext,
  ) => readonly string[] | Promise<readonly string[]>;
}

export type GcsStorageCredentialVendor = (
  context: IcebergRestStorageCredentialContext,
) => Promise<readonly StorageCredential[]>;

type GoogleAuthSdk = typeof import('google-auth-library');
type GoogleAuthClient = GcsSourceAuthClient;
type GcsScope = { bucket: string; keyPrefix: string; uriPrefix: string };

const googleCloudPlatformScope =
  'https://www.googleapis.com/auth/cloud-platform';
const objectListPrefixAttribute = 'storage.googleapis.com/objectListPrefix';
let googleAuthSdk: Promise<GoogleAuthSdk> | undefined;

async function loadGoogleAuthSdk(): Promise<GoogleAuthSdk> {
  googleAuthSdk ??= import('google-auth-library').catch((error: unknown) => {
    throw missingDependency(error, 'google-auth-library');
  });
  const loading = googleAuthSdk;
  try {
    return await loading;
  } catch (error) {
    if (googleAuthSdk === loading) {
      googleAuthSdk = undefined;
    }
    throw error;
  }
}

function isSettingResolver<Value>(
  value: unknown,
): value is (
  context: IcebergRestStorageCredentialContext,
) => Value | Promise<Value> {
  return typeof value === 'function';
}

async function setting<Value>(
  value: GcsStorageCredentialSetting<Value>,
  context: IcebergRestStorageCredentialContext,
): Promise<Value> {
  return isSettingResolver<Value>(value) ? await value(context) : value;
}

function gcsScope(location: string): GcsScope {
  const object = gcsLocation(location);
  if (
    location !== `gs://${object.bucket}/${object.name}` ||
    /[\0\r\n]/u.test(object.name) ||
    object.bucket.length < 3 ||
    object.bucket.length > 222 ||
    !/^[a-z0-9][a-z0-9._-]*[a-z0-9]$/u.test(object.bucket) ||
    object.bucket.includes('..')
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'GCS credential vending needs a valid bucket and canonical location',
    );
  }
  const key = object.name.replace(/\/+$/u, '');
  if (
    !key ||
    key.split('/').some((part) => part === '.' || part === '..')
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'GCS credential vending needs a table path within a bucket',
    );
  }
  const keyPrefix = key + '/';
  return {
    bucket: object.bucket,
    keyPrefix,
    uriPrefix: `gs://${object.bucket}/${keyPrefix}`,
  };
}

function uniqueScopes(locations: readonly string[]): GcsScope[] {
  if (
    !isStringArray(locations) ||
    locations.length === 0
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'At least one GCS table location is required',
    );
  }
  const scopes = new Map<string, GcsScope>();
  for (const location of locations) {
    const scope = gcsScope(location);
    scopes.set(scope.uriPrefix, scope);
  }
  return [...scopes.values()];
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every(
    (item: unknown) => typeof item === 'string',
  );
}

function accessBoundary(
  scopes: readonly GcsScope[],
  access: GcsStorageCredentialAccess,
) {
  const prefixes = new Map<string, Set<string>>();
  for (const scope of scopes) {
    const bucketPrefixes = prefixes.get(scope.bucket) ?? new Set<string>();
    bucketPrefixes.add(scope.keyPrefix);
    prefixes.set(scope.bucket, bucketPrefixes);
  }
  if (prefixes.size > 10) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'GCS credentials cannot cover more than 10 table buckets',
    );
  }
  return {
    accessBoundary: {
      accessBoundaryRules: [...prefixes].map(([bucket, keyPrefixes]) => ({
        availablePermissions: [
          access === 'read-only'
            ? 'inRole:roles/storage.objectViewer'
            : 'inRole:roles/storage.objectUser',
        ],
        availableResource:
          `//storage.googleapis.com/projects/_/buckets/${bucket}`,
        availabilityCondition: {
          expression: [...keyPrefixes].map((keyPrefix) => {
            const objectPrefix =
              `projects/_/buckets/${bucket}/objects/${keyPrefix}`;
            return `resource.name.startsWith(${JSON.stringify(objectPrefix)})` +
              ` || api.getAttribute(` +
              `${JSON.stringify(objectListPrefixAttribute)}, "")` +
              `.startsWith(${JSON.stringify(keyPrefix)})`;
          }).map((condition) => `(${condition})`).join(' || '),
        },
      })),
    },
  };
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

async function issueCredentials(
  options: GcsStorageCredentialVendorOptions,
  context: IcebergRestStorageCredentialContext,
  defaultAuthClient: () => Promise<GoogleAuthClient>,
): Promise<readonly StorageCredential[]> {
  const requestedAccess = options.access === undefined
    ? 'read-write'
    : await setting(options.access, context);
  if (
    requestedAccess !== 'read-only' && requestedAccess !== 'read-write'
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid GCS credential access');
  }
  const access = context.access === 'read-only'
    ? 'read-only'
    : requestedAccess;
  const locations = options.locations === undefined
    ? [context.metadata.location]
    : await options.locations(context);
  const scopes = uniqueScopes(locations);
  const authClient = options.authClient === undefined
    ? await defaultAuthClient()
    : await setting(options.authClient, context);
  const { DownscopedClient } = await loadGoogleAuthSdk();
  let response: { token?: string | null; expirationTime?: number | null };
  try {
    const downscoped = new DownscopedClient({
      authClient,
      credentialAccessBoundary: accessBoundary(scopes, access),
    });
    response = await downscoped.getAccessToken();
  } catch (cause) {
    if (context.request.signal.aborted) {
      throw cause;
    }
    if (cause instanceof IcebergError) {
      throw cause;
    }
    throw catalogError(
      'SERVICE_UNAVAILABLE',
      'Google STS could not issue table storage credentials',
      { cause },
    );
  }
  context.request.signal.throwIfAborted();
  const expiration = response.expirationTime;
  if (
    !response.token ||
    expiration === undefined ||
    expiration === null ||
    !Number.isSafeInteger(expiration) ||
    expiration <= Date.now()
  ) {
    throw catalogError(
      'SERVICE_UNAVAILABLE',
      'Google STS returned incomplete table credentials',
    );
  }
  return [{
    prefix: scopes.length === 1 ? scopes[0]?.uriPrefix ?? 'gs://' : 'gs://',
    config: {
      'gcs.oauth2.token': response.token,
      'gcs.oauth2.token-expires-at': String(expiration),
    },
  }];
}

/**
 * Create a credential loader that downscopes Google OAuth credentials to the
 * table's GCS object prefixes. The Google identity needs the selected storage
 * role on the target buckets; the access boundary narrows it to those paths.
 */
export function createGcsStorageCredentialVendor(
  options: GcsStorageCredentialVendorOptions = {},
): GcsStorageCredentialVendor {
  if (!options || typeof options !== 'object') {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid GCS credential vendor options',
    );
  }
  let defaultAuthClient: Promise<GoogleAuthClient> | undefined;
  const getDefaultAuthClient = async () => {
    defaultAuthClient ??= loadGoogleAuthSdk().then(({ GoogleAuth: Auth }) =>
      new Auth({ scopes: [googleCloudPlatformScope] }).getClient()
    );
    const loading = defaultAuthClient;
    try {
      return await loading;
    } catch (error) {
      if (defaultAuthClient === loading) {
        defaultAuthClient = undefined;
      }
      throw error;
    }
  };
  return async (context) => {
    context.request.signal.throwIfAborted();
    if (
      !requestedByClient(context.request) &&
      !credentialRefreshRequest(context.request)
    ) {
      return [];
    }
    return await issueCredentials(options, context, getDefaultAuthClient);
  };
}
