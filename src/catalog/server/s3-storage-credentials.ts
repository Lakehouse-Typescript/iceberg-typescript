import { catalogError, IcebergError, missingDependency } from '../errors.js';
import { s3Prefix } from '../../io/s3/location.js';
import type { StorageCredential } from '../rest/types.js';
import type { IcebergRestStorageCredentialContext } from './types.js';

export type S3StorageCredentialAccess = 'read-only' | 'read-write';

export type S3StorageCredentialSetting<Value> = Value | ((
  context: IcebergRestStorageCredentialContext,
) => Value | Promise<Value>);

export interface S3StorageCredentialVendorOptions {
  /** Role assumed for each authorized credential request. */
  roleArn: S3StorageCredentialSetting<string>;
  /** Defaults to the AWS SDK region provider chain; required for KMS keys. */
  region?: S3StorageCredentialSetting<string | undefined>;
  /** Set this for a custom STS endpoint, such as a local AWS emulator. */
  endpoint?: string | URL;
  /** Defaults to one hour. STS accepts values from 15 minutes to 12 hours. */
  durationSeconds?: number;
  /** Optional external ID used by the role trust policy. */
  externalId?: S3StorageCredentialSetting<string | undefined>;
  /** Defaults to read/write so catalog clients can write table data. */
  access?: S3StorageCredentialSetting<S3StorageCredentialAccess>;
  /** Defaults to `iceberg-catalog`. */
  roleSessionName?: S3StorageCredentialSetting<string>;
  /**
   * S3 locations covered by the session. Defaults to the table's metadata
   * location. Return every table location when files live in separate paths.
   */
  locations?: (
    context: IcebergRestStorageCredentialContext,
  ) => readonly string[] | Promise<readonly string[]>;
  /** KMS key ARNs used to encrypt the table's S3 objects. */
  kmsKeyArns?: (
    context: IcebergRestStorageCredentialContext,
  ) => readonly string[] | Promise<readonly string[]>;
}

export interface S3StorageCredentialVendor {
  (context: IcebergRestStorageCredentialContext):
    Promise<readonly StorageCredential[]>;
  /** Close cached STS clients when the server shuts down. */
  close(): void;
}

type StsSdk = typeof import('@aws-sdk/client-sts');
type StsClient = import('@aws-sdk/client-sts').STSClient;
type AssumeRoleCommandInput =
  import('@aws-sdk/client-sts').AssumeRoleCommandInput;
type AssumeRoleCommandOutput =
  import('@aws-sdk/client-sts').AssumeRoleCommandOutput;

interface S3Scope {
  bucket: string;
  keyPrefix: string;
  uriPrefix: string;
}

interface CompleteStsCredentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken: string;
  expiresAt: number;
}

let stsSdk: Promise<StsSdk> | undefined;

async function loadStsSdk(): Promise<StsSdk> {
  stsSdk ??= import('@aws-sdk/client-sts').catch((error: unknown) => {
    throw missingDependency(error, '@aws-sdk/client-sts');
  });
  return await stsSdk;
}

function isSettingResolver<Value>(
  value: unknown,
): value is (
  context: IcebergRestStorageCredentialContext,
) => Value | Promise<Value> {
  return typeof value === 'function';
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every(
    (item: unknown) => typeof item === 'string',
  );
}

async function setting<Value>(
  value: S3StorageCredentialSetting<Value>,
  context: IcebergRestStorageCredentialContext,
): Promise<Value> {
  return isSettingResolver<Value>(value) ? await value(context) : value;
}

function validateRoleArn(roleArn: string): string {
  if (typeof roleArn !== 'string') {
    throw catalogError('INVALID_ARGUMENT', 'Invalid S3 vending role ARN');
  }
  const parts = roleArn.split(':');
  if (
    parts.length < 6 ||
    parts[0] !== 'arn' ||
    !parts[1] ||
    parts[2] !== 'iam' ||
    !/^\d{12}$/u.test(parts[4] ?? '') ||
    !parts[5]?.startsWith('role/') ||
    parts[5].length <= 'role/'.length ||
    roleArn.includes('*') ||
    roleArn.includes('?')
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid S3 vending role ARN');
  }
  return parts[1];
}

function s3Scope(location: string): S3Scope {
  const { Bucket: bucket, Key: key } = s3Prefix(location, 'table location');
  const normalizedBucket = bucket.toLowerCase();
  const keyPrefix = key.replace(/\/+$/u, '') + '/';
  if (
    bucket !== normalizedBucket ||
    !/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u.test(bucket) ||
    !key ||
    /[*?]/u.test(keyPrefix) ||
    keyPrefix.includes('${')
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'S3 credential vending needs a table path without IAM wildcards',
    );
  }
  return {
    bucket,
    keyPrefix,
    uriPrefix: `s3://${bucket}/${keyPrefix}`,
  };
}

function uniqueScopes(locations: readonly string[]): S3Scope[] {
  if (
    !isStringArray(locations) ||
    locations.length === 0
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'At least one S3 table location is required',
    );
  }
  const scopes = new Map<string, S3Scope>();
  for (const location of locations) {
    const scope = s3Scope(location);
    scopes.set(scope.uriPrefix, scope);
  }
  return [...scopes.values()];
}

function kmsKeys(values: readonly string[] | undefined): string[] {
  if (values === undefined) {
    return [];
  }
  if (
    !isStringArray(values)
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid S3 table KMS keys');
  }
  for (const value of values) {
    if (
      !/^arn:[a-z0-9-]+:kms:[a-z0-9-]+:\d{12}:key\/[\w-]+$/u.test(value) ||
      /[*?]/u.test(value) ||
      value.includes('${')
    ) {
      throw catalogError('INVALID_ARGUMENT', 'Invalid S3 table KMS keys');
    }
  }
  return [...new Set(values)];
}

function kmsViaService(
  region: string | undefined,
  partition: string,
): string {
  if (!region || !/^[a-z0-9-]+$/u.test(region)) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'An AWS region is required to scope table KMS credentials',
    );
  }
  const suffix = partition === 'aws-cn'
    ? 'amazonaws.com.cn'
    : 'amazonaws.com';
  return `s3.${region}.${suffix}`;
}

function sessionPolicy(
  scopes: readonly S3Scope[],
  partition: string,
  region: string | undefined,
  access: S3StorageCredentialAccess,
  kmsKeyArns: readonly string[],
): string {
  const buckets = new Map<string, string[]>();
  for (const scope of scopes) {
    const prefixes = buckets.get(scope.bucket) ?? [];
    prefixes.push(scope.keyPrefix + '*');
    buckets.set(scope.bucket, prefixes);
  }
  const bucketArns = [...buckets.keys()].map(
    (bucket) => `arn:${partition}:s3:::${bucket}`,
  );
  const objectArns = scopes.map(
    (scope) => `arn:${partition}:s3:::${scope.bucket}/${scope.keyPrefix}*`,
  );
  const statements = [
    {
      Effect: 'Allow',
      Action: 's3:GetBucketLocation',
      Resource: bucketArns,
    },
    ...[...buckets].map(([bucket, prefixes]) => ({
      Effect: 'Allow',
      Action: 's3:ListBucket',
      Resource: `arn:${partition}:s3:::${bucket}`,
      Condition: { StringLike: { 's3:prefix': prefixes } },
    })),
    {
      Effect: 'Allow',
      Action: access === 'read-only'
        ? ['s3:GetObject']
        : [
          's3:GetObject',
          's3:PutObject',
          's3:DeleteObject',
          's3:AbortMultipartUpload',
          's3:ListMultipartUploadParts',
        ],
      Resource: objectArns,
    },
    ...(kmsKeyArns.length > 0
      ? [{
        Effect: 'Allow',
        Action: access === 'read-only'
          ? ['kms:Decrypt']
          : ['kms:Decrypt', 'kms:GenerateDataKey'],
        Resource: kmsKeyArns,
        // Bucket Keys use bucket ARN context; S3 access remains prefix-scoped.
        Condition: {
          StringEquals: {
            'kms:ViaService': kmsViaService(region, partition),
          },
          StringLike: {
            'kms:EncryptionContext:aws:s3:arn': [
              ...objectArns,
              ...bucketArns,
            ],
          },
        },
      }]
      : []),
  ];
  const policy = JSON.stringify({
    Version: '2012-10-17',
    Statement: statements,
  });
  if (policy.length > 2048) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'S3 locations exceed the AWS STS session policy size limit',
    );
  }
  return policy;
}

function sessionName(value: string): string {
  if (!/^[\w+=,.@-]{2,64}$/u.test(value)) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid S3 credential role session name',
    );
  }
  return value;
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

function completeStsCredentials(
  response: AssumeRoleCommandOutput,
): CompleteStsCredentials {
  const credentials = response.Credentials;
  const expiresAt = credentials?.Expiration?.getTime();
  if (
    !credentials?.AccessKeyId ||
    !credentials.SecretAccessKey ||
    !credentials.SessionToken ||
    expiresAt === undefined ||
    !Number.isSafeInteger(expiresAt) ||
    expiresAt <= Date.now()
  ) {
    throw catalogError(
      'SERVICE_UNAVAILABLE', 'AWS STS returned incomplete table credentials',
    );
  }
  return {
    accessKeyId: credentials.AccessKeyId,
    secretAccessKey: credentials.SecretAccessKey,
    sessionToken: credentials.SessionToken,
    expiresAt,
  };
}

function effectiveAccess(
  requestedAccess: unknown,
  context: IcebergRestStorageCredentialContext,
): S3StorageCredentialAccess {
  if (
    requestedAccess !== 'read-only' && requestedAccess !== 'read-write'
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid S3 credential access');
  }
  return context.access === 'read-only' ? 'read-only' : requestedAccess;
}

async function assumeRole(
  getClient: (region: string | undefined) => Promise<StsClient>,
  region: string | undefined,
  input: AssumeRoleCommandInput,
  signal: AbortSignal,
): Promise<AssumeRoleCommandOutput> {
  const { AssumeRoleCommand } = await loadStsSdk();
  try {
    const client = await getClient(region);
    return await client.send(
      new AssumeRoleCommand(input),
      { abortSignal: signal },
    );
  } catch (cause) {
    if (signal.aborted) {
      throw cause;
    }
    if (cause instanceof IcebergError) {
      throw cause;
    }
    throw catalogError(
      'SERVICE_UNAVAILABLE',
      'AWS STS could not issue table storage credentials',
      { cause },
    );
  }
}

function stsEndpoint(value: string | URL | undefined): string | undefined {
  if (value === undefined) {
    return;
  }
  const url = new URL(value);
  if (
    (url.protocol !== 'https:' && url.protocol !== 'http:') ||
    url.username || url.password || url.search || url.hash
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid AWS STS endpoint');
  }
  return url.toString();
}

async function issueCredentials(
  options: S3StorageCredentialVendorOptions,
  context: IcebergRestStorageCredentialContext,
  durationSeconds: number,
  getClient: (region: string | undefined) => Promise<StsClient>,
): Promise<readonly StorageCredential[]> {
  const roleArn = await setting(options.roleArn, context);
  const partition = validateRoleArn(roleArn);
  const region = options.region === undefined
    ? undefined
    : await setting(options.region, context);
  const requestedAccess = options.access === undefined
    ? 'read-write'
    : await setting(options.access, context);
  const access = effectiveAccess(requestedAccess, context);
  const locations = options.locations === undefined
    ? [context.metadata.location]
    : await options.locations(context);
  const scopes = uniqueScopes(locations);
  const kmsKeyArns = options.kmsKeyArns === undefined
    ? []
    : kmsKeys(await options.kmsKeyArns(context));
  const policy = sessionPolicy(
    scopes, partition, region, access, kmsKeyArns,
  );
  const roleSessionName = options.roleSessionName === undefined
    ? 'iceberg-catalog'
    : await setting(options.roleSessionName, context);
  const externalId = options.externalId === undefined
    ? undefined
    : await setting(options.externalId, context);
  const response = await assumeRole(
    getClient,
    region,
    {
      RoleArn: roleArn,
      RoleSessionName: sessionName(roleSessionName),
      DurationSeconds: durationSeconds,
      Policy: policy,
      ...(externalId !== undefined && { ExternalId: externalId }),
    },
    context.request.signal,
  );
  const credentials = completeStsCredentials(response);
  const credentialPrefix = scopes.length === 1
    ? scopes[0]?.uriPrefix ?? 's3'
    : 's3';
  return [{
    prefix: credentialPrefix,
    config: {
      's3.access-key-id': credentials.accessKeyId,
      's3.secret-access-key': credentials.secretAccessKey,
      's3.session-token': credentials.sessionToken,
      's3.session-token-expires-at-ms': String(credentials.expiresAt),
      ...(region !== undefined && { 'client.region': region }),
    },
  }];
}

/**
 * Create a credential loader that assumes an AWS role with a session policy
 * restricted to the table's S3 location. Configure the role with the required
 * S3 permissions; the session policy narrows them to the returned locations.
 */
export function createS3StorageCredentialVendor(
  options: S3StorageCredentialVendorOptions,
): S3StorageCredentialVendor {
  if (
    !options || typeof options !== 'object' || options.roleArn === undefined
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'An S3 vending role ARN is required',
    );
  }
  const durationSeconds = options.durationSeconds ?? 3600;
  if (
    !Number.isSafeInteger(durationSeconds) ||
    durationSeconds < 900 ||
    durationSeconds > 43200
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid S3 credential duration',
    );
  }
  const endpoint = stsEndpoint(options.endpoint);
  const clients = new Map<string, Promise<StsClient>>();

  async function getClient(region: string | undefined): Promise<StsClient> {
    const key = `${region ?? ''}\0${endpoint ?? ''}`;
    let client = clients.get(key);
    if (client === undefined) {
      client = loadStsSdk().then(({ STSClient }) => new STSClient({
        ...(region !== undefined && { region }),
        ...(endpoint !== undefined && { endpoint }),
      }));
      clients.set(key, client);
    }
    return await client;
  }

  const vendor = async (context: IcebergRestStorageCredentialContext) => {
    context.request.signal.throwIfAborted();
    if (
      !requestedByClient(context.request) &&
      !credentialRefreshRequest(context.request)
    ) {
      return [];
    }
    return await issueCredentials(options, context, durationSeconds, getClient);
  };

  return Object.assign(vendor, {
    close() {
      for (const client of clients.values()) {
        void client.then(
          (resolved) => resolved.destroy(),
          () => undefined,
        );
      }
      clients.clear();
    },
  });
}
