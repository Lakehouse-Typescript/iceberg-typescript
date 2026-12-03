import { catalogError } from '../../errors.js';
import type { CoreWritableFileIO } from '../../../io/files/file-io.js';
import {
  GcsFileIOError,
  gcsDirectory,
  gcsEndpoint,
  gcsFileIOBinding,
  gcsLocation,
  isGcsLocation,
} from '../../../io/gcs/file-io.js';
import type { GcsFileIOOptions, GcsLocation } from '../../../io/gcs/file-io.js';
import type { RestFileIOContext, RestTableResponse } from '../types.js';
import { restStorageFileIO } from '../storage-file-io.js';
import { storageCredentialScopes, withStorageCredentialRefresh }
  from '../../../io/locations/credentials.js';
import type { StorageBinding, StorageProperties }
  from '../../../io/locations/credentials.js';

export interface RestGcsOptions extends Omit<GcsFileIOOptions, 'signal'> {
  anonymous?: boolean;
}

type GcsBinding = ReturnType<typeof gcsFileIOBinding>;

function prefixLength(prefix: string, object: GcsLocation): number {
  if (/^(?:gcp|gcs|gs|gs:\/\/)$/i.test(prefix)) {
    return 0;
  }
  const parts = /^gs:\/\/([^/?#]+)(?:\/([^?#]*))?$/.exec(prefix);
  if (!parts || parts[1] !== object.bucket) {
    return -1;
  }
  const name = parts[2] ?? '';
  return object.name.startsWith(name) ? 1 + name.length : -1;
}

function credentialFrom(
  config: StorageProperties,
): { token: string; expiresAt: number } | undefined {
  const token = config['gcs.oauth2.token'];
  const expires = config['gcs.oauth2.token-expires-at'];
  if (token === undefined && expires === undefined) {
    return;
  }
  if (!token) {
    throw catalogError('INVALID_RESPONSE', 'Incomplete GCS credentials');
  }
  const expiresAt = expires === undefined ? Infinity : Number(expires);
  if (
    expires !== undefined &&
    (!/^\d+$/.test(expires) || !Number.isSafeInteger(expiresAt))
  ) {
    throw catalogError(
      'INVALID_RESPONSE',
      'Invalid GCS credential expiration',
    );
  }
  return { token, expiresAt };
}

function gcsClientCache(
  clients: WeakMap<StorageProperties, GcsBinding>,
  endpoint: URL,
  base: StorageProperties,
  options: RestGcsOptions,
  signal: AbortSignal | undefined,
) {
  return (
    config: StorageProperties,
    token: GcsFileIOOptions['token'],
  ): GcsBinding => {
    const cached = clients.get(config);
    if (cached) {
      return cached;
    }
    const advertised = config['gcs.service.host'] ?? base['gcs.service.host'];
    if (
      advertised !== undefined &&
      gcsEndpoint(advertised).href !== endpoint.href
    ) {
      throw catalogError(
        'INVALID_RESPONSE',
        'The GCS endpoint advertised by the catalog requires a matching ' +
          'client endpoint',
      );
    }
    const userProject =
      options.userProject ??
      config['gcs.user-project'] ??
      base['gcs.user-project'];
    const kmsKeyName =
      options.kmsKeyName ??
      config['gcs.kms-key-name'] ??
      base['gcs.kms-key-name'];
    const binding = gcsFileIOBinding({
      endpoint,
      ...(signal && { signal }),
      ...(options.timeoutMs !== undefined && { timeoutMs: options.timeoutMs }),
      ...(options.resumable !== undefined && { resumable: options.resumable }),
      ...(token !== undefined && { token }),
      ...(userProject !== undefined && { userProject }),
      ...(kmsKeyName !== undefined && { kmsKeyName }),
    });
    clients.set(config, binding);
    return binding;
  };
}

export function restGcsFileIO(
  local: CoreWritableFileIO,
  table: RestTableResponse,
  context: RestFileIOContext,
  properties: StorageProperties,
  options: RestGcsOptions,
  signal?: AbortSignal,
): CoreWritableFileIO {
  const base = { ...properties, ...table.config };
  const scopes = storageCredentialScopes(
    table.storageCredentials,
    context.loadCredentials,
    prefixLength,
  );
  const clients = new WeakMap<StorageProperties, GcsBinding>();
  const endpoint = gcsEndpoint(options.endpoint);
  const anonymous =
    options.anonymous ?? base['gcs.no-auth']?.toLowerCase() === 'true';

  const client = gcsClientCache(clients, endpoint, base, options, signal);
  const get = async (
    object: GcsLocation,
    renew = true,
  ): Promise<StorageBinding<GcsBinding>> => {
    const config = scopes.select(object, (candidate) =>
      (credentialFrom(candidate)?.expiresAt ?? 0) > Date.now(),
    );
    const credentials = config
      ? credentialFrom(config)
      : (credentialFrom(table.config) ?? credentialFrom(properties));
    const refreshEnabled =
      (
        config?.['gcs.oauth2.refresh-credentials-enabled'] ??
        base['gcs.oauth2.refresh-credentials-enabled']
      )?.toLowerCase() !== 'false';
    const expired =
      credentials !== undefined && credentials.expiresAt <= Date.now();
    const missing =
      credentials === undefined &&
      (config !== undefined || (options.token === undefined && !anonymous));
    if ((expired || missing) && renew && refreshEnabled) {
      await scopes.renew();
      return get(object, false);
    }
    if (expired) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'GCS credentials expired',
      );
    }
    if (missing) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'The catalog did not supply credentials for the GCS object',
      );
    }
    return {
      binding: client(config ?? base, credentials?.token ?? options.token),
      scope: config,
      generation: scopes.generation,
      refreshable: credentials !== undefined && refreshEnabled,
    };
  };

  const use = async <T>(
    path: string,
    operation: (binding: GcsBinding) => Promise<T>,
  ): Promise<T> => {
    const object = gcsLocation(path);
    return withStorageCredentialRefresh(
      scopes, (renew) => get(object, renew), operation,
      (error) => error instanceof GcsFileIOError && error.status === 401,
    );
  };
  const io = restStorageFileIO<GcsBinding, GcsBinding['auth']>(
    local, isGcsLocation, use, {
      writerTarget: (binding) => binding.auth,
      list: async (path) => ((await get(gcsDirectory(path))).binding).io,
    },
  );
  return io;
}
