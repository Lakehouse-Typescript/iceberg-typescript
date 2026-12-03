import { catalogError } from '../../errors.js';
import {
  AzureFileIOError,
  azureDirectory,
  azureEndpoint,
  azureEndpointResolver,
  azureFileIOBinding,
  azureLocation,
  azureServiceHost,
  isAzureLocation,
  parseAzureLocation,
} from '../../../io/azure/file-io.js';
import type {
  AzureFileIOOptions,
  AzureLocation,
  AzureStorageCredentials,
} from '../../../io/azure/file-io.js';
import type { CoreWritableFileIO } from '../../../io/files/file-io.js';
import {
  isOneLakeStorageHost,
  parseOneLakeCredentialPrefix,
} from '../../../io/azure/location.js';
import type { RestFileIOContext, RestTableResponse } from '../types.js';
import { restStorageFileIO } from '../storage-file-io.js';
import { storageCredentialScopes, withStorageCredentialRefresh }
  from '../../../io/locations/credentials.js';
import type { StorageBinding, StorageProperties }
  from '../../../io/locations/credentials.js';

export interface RestAzureOptions extends Omit<AzureFileIOOptions, 'signal'> {
  anonymous?: boolean;
}

type AzureBinding = ReturnType<typeof azureFileIOBinding>;

function prefixLength(prefix: string, file: AzureLocation): number {
  if (/^(?:adls|azure|(?:abfss?|wasbs?)(?::\/\/)?)$/i.test(prefix)) {
    return 0;
  }
  if (
    prefix === file.account ||
    azureServiceHost(prefix) === azureServiceHost(file.host)
  ) {
    return 1;
  }
  const oneLake = isOneLakeStorageHost(file.host);
  const path = parseAzureLocation(prefix) ??
    (oneLake ? parseOneLakeCredentialPrefix(prefix) : undefined);
  if (
    !path ||
    path.container !== file.container ||
    azureServiceHost(path.host) !== azureServiceHost(file.host)
  ) {
    return -1;
  }
  if (oneLake) {
    const directory = path.name.replace(/\/+$/, '');
    return !directory ||
      file.name === directory ||
      file.name.startsWith(directory + '/')
      ? 2 + directory.length
      : -1;
  }
  return file.name.startsWith(path.name) ? 2 + path.name.length : -1;
}

const sasProperty = 'adls.sas-token.';
const expiryProperty = 'adls.sas-token-expires-at-ms.';

function storageQualifiers(file: AzureLocation): readonly string[] {
  return [
    file.host,
    azureServiceHost(file.host),
    azureServiceHost(file.host, 'dfs'),
    file.account,
  ];
}

function credentialFrom(
  config: StorageProperties,
  file: AzureLocation,
): { value: AzureStorageCredentials; expiresAt: number } | undefined {
  const qualifier = storageQualifiers(file).find(
    (host) =>
      config[sasProperty + host] !== undefined ||
      config[expiryProperty + host] !== undefined,
  );
  if (qualifier === undefined) {
    const token = config['adls.token'];
    if (token !== undefined) {
      return { value: { token }, expiresAt: Infinity };
    }
    return;
  }
  const sasToken = config[sasProperty + qualifier];
  const expiry = config[expiryProperty + qualifier] ??
    (isOneLakeStorageHost(file.host) ? config['expiration-time'] : undefined);
  if (!sasToken) {
    throw catalogError(
      'INVALID_RESPONSE',
      'Incomplete Azure SAS credentials',
    );
  }
  const expiresAt = expiry === undefined ? Infinity : Number(expiry);
  if (
    expiry !== undefined &&
    (!/^\d+$/.test(expiry) || !Number.isSafeInteger(expiresAt))
  ) {
    throw catalogError(
      'INVALID_RESPONSE',
      'Invalid Azure credential expiration',
    );
  }
  return { value: { sasToken }, expiresAt };
}

function rejected(error: unknown): boolean {
  return (
    error instanceof AzureFileIOError &&
    (error.status === 401 ||
      (error.status === 403 &&
        (error.code === 'AuthenticationFailed' ||
          error.code === 'InvalidAuthenticationInfo' ||
          error.code === 'ExpiredAuthenticationToken')))
  );
}

function assertAdvertisedEndpoint(
  address: AzureLocation,
  endpoint: URL,
  config: StorageProperties | undefined,
  base: StorageProperties,
): void {
  const keys = storageQualifiers(address).map(
    (host) => 'adls.connection-string.' + host,
  );
  const configured =
    keys.map((key) => config?.[key]).find((value) => value !== undefined) ??
    keys.map((key) => base[key]).find((value) => value !== undefined);
  if (configured !== undefined) {
    const advertised = azureEndpoint(configured);
    advertised.hostname = azureServiceHost(advertised.hostname);
    if (advertised.href !== endpoint.href) {
      throw catalogError(
        'INVALID_RESPONSE',
        'The Azure endpoint advertised by the catalog requires a ' +
          'matching client endpoint',
      );
    }
  }
}

export function restAzureFileIO(
  local: CoreWritableFileIO,
  table: RestTableResponse,
  context: RestFileIOContext,
  properties: StorageProperties,
  options: RestAzureOptions,
  signal?: AbortSignal,
): CoreWritableFileIO {
  const base = { ...properties, ...table.config };
  const scopes = storageCredentialScopes(
    table.storageCredentials,
    context.loadCredentials,
    prefixLength,
  );
  const endpointFor = azureEndpointResolver(options.endpoints);

  const get = async (
    address: AzureLocation,
    renew = true,
  ): Promise<StorageBinding<AzureBinding>> => {
    const config = scopes.select(
      address,
      (candidate) =>
        (credentialFrom(candidate, address)?.expiresAt ?? 0) > Date.now(),
      address.host,
    );
    const scoped = config && credentialFrom(config, address);
    const credential =
      scoped ??
      credentialFrom(table.config, address) ??
      credentialFrom(properties, address);
    const refreshEnabled =
      (
        config?.['adls.refresh-credentials-enabled'] ??
        base['adls.refresh-credentials-enabled']
      )?.toLowerCase() !== 'false';
    const expired =
      credential !== undefined && credential.expiresAt <= Date.now();
    const missing =
      credential === undefined &&
      options.credentials === undefined &&
      options.anonymous !== true;
    if ((expired || missing) && renew && refreshEnabled) {
      await scopes.renew();
      return get(address, false);
    }
    if (expired) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'Azure storage credentials expired',
      );
    }
    if (missing) {
      throw catalogError(
        'AUTHENTICATION_FAILED',
        'The catalog did not supply credentials for the Azure object',
      );
    }

    const endpoint = endpointFor(address);
    assertAdvertisedEndpoint(address, endpoint, config, base);
    const credentials = credential?.value ?? options.credentials;
    return {
      binding: azureFileIOBinding({
        endpoints: { [address.host]: endpoint },
        ...(credentials !== undefined && { credentials }),
        ...(options.timeoutMs !== undefined && {
          timeoutMs: options.timeoutMs,
        }),
        ...(options.blockUpload !== undefined && {
          blockUpload: options.blockUpload,
        }),
        ...(signal && { signal }),
      }),
      scope: scoped ? config : undefined,
      generation: scopes.generation,
      refreshable: credential !== undefined && refreshEnabled,
    };
  };

  const use = async <T>(
    path: string,
    operation: (binding: AzureBinding) => Promise<T>,
  ): Promise<T> => {
    const address = azureLocation(path);
    return withStorageCredentialRefresh(
      scopes, (renew) => get(address, renew), operation, rejected, address.host,
    );
  };

  const io = restStorageFileIO<AzureBinding, AzureBinding['operations']>(
    local, isAzureLocation, use, {
      writerTarget: (binding) => binding.operations,
      list: async (path) => ((await get(azureDirectory(path))).binding).io,
    },
  );
  return io;
}
