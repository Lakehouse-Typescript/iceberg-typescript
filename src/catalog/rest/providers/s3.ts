import { catalogError } from '../../errors.js';
import type {
  CoreWritableFileIO,
  WritableFileIO,
} from '../../../io/files/file-io.js';
import type {
  RestFileIOContext, RestS3Options, RestTableResponse,
} from '../types.js';
import { restStorageFileIO } from '../storage-file-io.js';
import {
  isS3Location,
  s3Directory,
  s3Endpoint,
  s3FileIOBinding,
  s3Location,
} from '../../../io/s3/file-io.js';
import type {
  S3Credentials,
  S3FileIOOptions,
} from '../../../io/s3/types.js';
import type { S3HttpAgents } from '../../../io/s3/file-io.js';
import type { S3Location } from '../../../io/s3/location.js';
import { storageCredentialScopes, withStorageCredentialRefresh }
  from '../../../io/locations/credentials.js';
import type { StorageBinding, StorageProperties as PropertyMap }
  from '../../../io/locations/credentials.js';

type S3Binding = ReturnType<typeof s3FileIOBinding>;

function prefixLength(
  prefix: string,
  { Bucket: bucket, Key: objectKey }: S3Location,
): number {
  if (/^s3(?:a|n)?(?::\/\/)?$/i.test(prefix)) {
    return 0;
  }
  const parts = /^s3(?:a|n)?:\/\/([^/?#]+)(?:\/([^?#]*))?$/is.exec(prefix);
  if (!parts || parts[1] !== bucket) {
    return -1;
  }
  const keyPrefix = parts[2] ?? '';
  return objectKey.startsWith(keyPrefix) ? 1 + keyPrefix.length : -1;
}

function credentialFrom(config: PropertyMap): S3Credentials | undefined {
  const accessKeyId = config['s3.access-key-id'];
  const secretAccessKey = config['s3.secret-access-key'];
  const sessionToken = config['s3.session-token'];
  const expiresAt = config['s3.session-token-expires-at-ms'];
  if (
    accessKeyId === undefined &&
    secretAccessKey === undefined &&
    sessionToken === undefined &&
    expiresAt === undefined
  ) {
    return;
  }
  if (!accessKeyId || !secretAccessKey) {
    throw catalogError('INVALID_RESPONSE', 'Incomplete S3 credentials');
  }
  let expiration: Date | undefined;
  if (expiresAt !== undefined) {
    const millis = Number(expiresAt);
    if (
      !/^\d+$/.test(expiresAt) ||
      !Number.isSafeInteger(millis) ||
      millis > 8.64e15
    ) {
      throw catalogError(
        'INVALID_RESPONSE',
        'Invalid S3 credential expiration',
      );
    }
    expiration = new Date(millis);
  }
  return {
    accessKeyId,
    secretAccessKey,
    ...(sessionToken !== undefined && { sessionToken }),
    ...(expiration && { expiration }),
  };
}

function isEnabled(value: string | undefined): boolean {
  return value?.toLowerCase() === 'true';
}

function s3ClientCache(
  clients: WeakMap<PropertyMap, S3Binding>,
  base: PropertyMap,
  options: RestS3Options,
  context: RestFileIOContext,
  agents: S3HttpAgents,
  signal: AbortSignal | undefined,
) {
  return (
    config: PropertyMap,
    auth: NonNullable<S3FileIOOptions['credentials']> | 'remote',
  ): S3Binding => {
    const cached = clients.get(config);
    if (cached) {
      return cached;
    }
    const settings = { ...base, ...config };
    const advertised = settings['s3.endpoint'];
    const endpoint =
      options.endpoint === undefined ? undefined : s3Endpoint(options.endpoint);
    if (
      advertised !== undefined &&
      s3Endpoint(advertised).href !== endpoint?.href
    ) {
      throw catalogError(
        'INVALID_RESPONSE',
        'The S3 endpoint advertised by the catalog requires a matching ' +
          'client endpoint',
      );
    }
    const region =
      options.region ?? settings['client.region'] ?? settings['s3.region'];
    const binding = s3FileIOBinding(
      {
        ...(endpoint && { endpoint }),
        ...(region !== undefined && { region }),
        ...(signal && { signal }),
        ...(options.timeoutMs !== undefined && {
          timeoutMs: options.timeoutMs,
        }),
        pathStyle:
          options.pathStyle ?? isEnabled(settings['s3.path-style-access']),
        crossRegion:
          options.crossRegion ??
          isEnabled(settings['s3.cross-region-access-enabled']),
        ...(options.multipart !== undefined && {
          multipart: options.multipart,
        }),
        ...(options.uploadRecovery !== undefined && {
          uploadRecovery: options.uploadRecovery,
        }),
        ...(auth === 'remote'
          ? { signStorageRequest: context.signStorageRequest }
          : { credentials: auth }),
      },
      agents,
    );
    clients.set(config, binding);
    return binding;
  };
}

export function restS3FileIO(
  local: CoreWritableFileIO,
  table: RestTableResponse,
  context: RestFileIOContext,
  properties: PropertyMap,
  options: RestS3Options,
  agents: S3HttpAgents,
  signal?: AbortSignal,
): WritableFileIO {
  const base = { ...properties, ...table.config };
  const remoteSigning =
    options.remoteSigning !== false &&
    isEnabled(base['s3.remote-signing-enabled']);
  const clients = new WeakMap<PropertyMap, S3Binding>();
  const scopes = storageCredentialScopes(
    table.storageCredentials,
    context.loadCredentials,
    prefixLength,
    () => {
      clients.delete(base);
    },
  );
  const client = s3ClientCache(
    clients, base, options, context, agents, signal,
  );
  const credentialsIn = (config: PropertyMap): S3Credentials | undefined =>
    config === base
      ? (credentialFrom(table.config) ?? credentialFrom(properties))
      : credentialFrom(config);
  const isUsable = (config: PropertyMap): boolean => {
    const credential = credentialFrom(config);
    return credential !== undefined &&
      (credential.expiration?.valueOf() ?? Infinity) > Date.now();
  };

  const select = async (
    location: S3Location,
    canRefresh = true,
  ): Promise<StorageBinding<S3Binding>> => {
    if (remoteSigning) {
      return {
        binding: client(base, 'remote'),
        scope: undefined,
        generation: scopes.generation,
        refreshable: false,
      };
    }
    let selected = scopes.select(location, isUsable) ?? base;
    let credentials = credentialsIn(selected);
    if (
      canRefresh &&
      ((credentials?.expiration &&
        credentials.expiration.valueOf() <= Date.now()) ||
        (!credentials &&
          selected === base &&
          options.credentials === undefined))
    ) {
      await scopes.renew();
      selected = scopes.select(location, isUsable) ?? base;
      credentials = credentialsIn(selected);
    }
    if (
      credentials?.expiration &&
      credentials.expiration.valueOf() <= Date.now()
    ) {
      throw catalogError('AUTHENTICATION_FAILED', 'S3 credentials expired');
    }
    const auth =
      credentials ?? (selected === base ? options.credentials : undefined);
    if (auth === undefined) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'The catalog did not supply credentials for the S3 object',
      );
    }
    return {
      binding: client(selected, auth),
      scope: selected === base ? undefined : selected,
      generation: scopes.generation,
      refreshable: true,
    };
  };
  const use = async <T>(
    path: string,
    operation: (binding: S3Binding) => Promise<T>,
  ): Promise<T> => {
    const location = s3Location(path);
    return withStorageCredentialRefresh(
      scopes, (renew) => select(location, renew), operation,
      (error) => error instanceof Error &&
        ['ExpiredToken', 'ExpiredTokenException'].includes(error.name),
    );
  };
  const io = restStorageFileIO<S3Binding, S3Binding['client']>(
    local, isS3Location, use, {
      writerTarget: (binding) => binding.client,
    list: async (path) => (await select(s3Directory(path))).binding.io,
    },
  );
  if (options.conditionalDelete === false) {
    const { deleteFileIfUnchanged: _deleteFileIfUnchanged, ...unconditional } =
      io;
    return unconditional;
  }
  return io;
}
