import { IcebergError } from '../../errors.js';
export interface AzureLocation {
  account: string;
  host: string;
  container: string;
  name: string;
}

const azureScheme = /^(?:abfss?|wasbs?):\/\//i;
let storageHost: RegExp | undefined;
const oneLakeHost =
  /^((?:[a-z0-9]+-)?onelake)\.(?:dfs|blob)\.fabric\.microsoft\.com$/;
const azureContainer = /^\$?[a-z0-9][a-z0-9-]*$/;
const oneLakeWorkspace = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;

export function isOneLakeStorageHost(host: string): boolean {
  return oneLakeHost.test(host);
}

function matchStorageHost(host: string): RegExpExecArray | null {
  storageHost ??= new RegExp(
    '^([a-z0-9]{3,24}(?:-secondary)?)\\.(?:dfs|blob)\\.((?:privatelin' +
      'k\\.)?core\\.(?:windows\\.net|usgovcloudapi\\.net|chinacloudapi' +
      '\\.cn))$',
  );
  return storageHost.exec(host);
}

export function isAzureStorageHost(host: string): boolean {
  return matchStorageHost(host) !== null || isOneLakeStorageHost(host);
}

export function isAzureLocation(location: string): boolean {
  return azureScheme.test(location);
}

export function parseAzureLocation(
  location: string,
): AzureLocation | undefined {
  if (!isAzureLocation(location)) {
    return;
  }
  const parts =
    /^([^@/]+)@([A-Za-z0-9.-]+)(?:\/([^\r\n]*))?$/.exec(
      location.replace(azureScheme, ''),
    );
  const [, container, hostname, name = ''] = parts ?? [];
  if (!container || !hostname) {
    return;
  }
  const host = hostname.toLowerCase();
  if (isOneLakeStorageHost(host)) {
    return oneLakeWorkspace.test(container)
      ? { account: 'onelake', host, container, name }
      : undefined;
  }
  const [account] = host.split('.');
  if (
    !azureContainer.test(container) ||
    !account ||
    !/^[a-z0-9]{3,24}(?:-secondary)?$/.test(account)
  ) {
    return;
  }
  return { account, host, container, name };
}

export function parseOneLakeCredentialPrefix(
  prefix: string,
): AzureLocation | undefined {
  const [, host, path] =
    /^https:\/\/([a-z0-9.-]+)\/([^?#]+)$/i.exec(prefix) ?? [];
  if (!host || !path || !isOneLakeStorageHost(host.toLowerCase())) {
    return;
  }
  try {
    const parts = path.split('/').map((part) => decodeURIComponent(part));
    const [workspace, ...name] = parts;
    if (
      !workspace ||
      parts.some((part) =>
        /[/\\\r\n\0]/.test(part) || part === '.' || part === '..',
      )
    ) {
      return;
    }
    return parseAzureLocation(
      'abfss://' + workspace + '@' + host + '/' + name.join('/'),
    );
  } catch (error) {
    if (!(error instanceof URIError)) {
      throw error;
    }
  }
}

export function azureLocation(value: string): AzureLocation {
  const path = parseAzureLocation(value);
  if (
    !path?.name ||
    path.name.split('/').some((part) => part === '.' || part === '..')
  ) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Azure object location');
  }
  return path;
}

export function azureDirectory(location: string): AzureLocation {
  const parsed = parseAzureLocation(location);
  if (
    !parsed ||
    parsed.name.split('/').some((part) => part === '.' || part === '..')
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid Azure listing directory',
    );
  }
  const prefix = parsed.name.replace(/\/+$/, '');
  return { ...parsed, name: prefix ? prefix + '/' : '' };
}

export function azureServiceHost(
  host: string,
  service: 'blob' | 'dfs' = 'blob',
): string {
  const parts = matchStorageHost(host);
  if (parts) {
    return parts[1] + '.' + service + '.' + parts[2];
  }
  const oneLake = oneLakeHost.exec(host);
  return oneLake ? oneLake[1] + '.' + service + '.fabric.microsoft.com' : host;
}
