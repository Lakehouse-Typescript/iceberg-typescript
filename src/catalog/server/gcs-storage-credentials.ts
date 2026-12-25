import { catalogError, IcebergError } from '../errors.js';
import { gcsLocation } from '../../io/gcs/location.js';
import type { StorageCredential } from '../rest/types.js';
import { createOptionalDependencyLoader } from
  '../../runtime/optional-dependency.js';
import {
  resolveCredentialSetting,
  resolveStorageCredentialAccess,
  resolveStorageCredentialLocations,
  shouldIssueStorageCredentials,
  uniqueStorageScopes,
} from './storage-credentials.js';
import type {
  StorageCredentialAccess,
  StorageCredentialLocations,
  StorageCredentialSetting,
} from './storage-credentials.js';
import type { IcebergRestStorageCredentialContext } from './types.js';

export type GcsStorageCredentialAccess = StorageCredentialAccess;

export type GcsStorageCredentialSetting<Value> =
  StorageCredentialSetting<Value>;

/** The part of a Google auth client used to downscope credentials. */
export interface GcsSourceAuthClient {
  getAccessToken(): Promise<{ token?: string | null }>;
  readonly credentials?: { expiry_date?: number | null };
}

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
  locations?: StorageCredentialLocations;
}

export type GcsStorageCredentialVendor = (
  context: IcebergRestStorageCredentialContext,
) => Promise<readonly StorageCredential[]>;

type GoogleAuthSdk = typeof import('google-auth-library');
type GoogleAuthClient = import('google-auth-library').AuthClient;
type GcsScope = { bucket: string; keyPrefix: string; uriPrefix: string };

const googleCloudPlatformScope =
  'https://www.googleapis.com/auth/cloud-platform';
const objectListPrefixAttribute = 'storage.googleapis.com/objectListPrefix';
const loadGoogleAuthSdk = createOptionalDependencyLoader<GoogleAuthSdk>(
  'google-auth-library',
  () => import('google-auth-library'),
  { retryOnFailure: true },
);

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
  return uniqueStorageScopes(
    locations,
    gcsScope,
    (scope) => scope.uriPrefix,
    'At least one GCS table location is required',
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

// A custom source may refresh its expiry when it returns a token. Forward
// both through the SDK client used for this one downscoping request.
function googleAuthClient(
  sdk: GoogleAuthSdk,
  source: GcsSourceAuthClient,
): GoogleAuthClient {
  if (source instanceof sdk.AuthClient) {return source;}
  const client = new sdk.OAuth2Client();
  client.getAccessToken = async () => {
    const result = await source.getAccessToken();
    client.credentials.expiry_date = source.credentials?.expiry_date ?? null;
    return result;
  };
  return client;
}

async function issueCredentials(
  options: GcsStorageCredentialVendorOptions,
  context: IcebergRestStorageCredentialContext,
  defaultAuthClient: () => Promise<GoogleAuthClient>,
): Promise<readonly StorageCredential[]> {
  const access = await resolveStorageCredentialAccess(
    options.access,
    context,
    'Invalid GCS credential access',
  );
  const locations = await resolveStorageCredentialLocations(
    options.locations, context,
  );
  const scopes = uniqueScopes(locations);
  const authClient = options.authClient === undefined
    ? await defaultAuthClient()
    : await resolveCredentialSetting(options.authClient, context);
  const sdk = await loadGoogleAuthSdk();
  let response: { token?: string | null; expirationTime?: number | null };
  try {
    const downscoped = new sdk.DownscopedClient({
      authClient: googleAuthClient(sdk, authClient),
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
    if (!shouldIssueStorageCredentials(context.request)) {
      return [];
    }
    return await issueCredentials(options, context, getDefaultAuthClient);
  };
}
