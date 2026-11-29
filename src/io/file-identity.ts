import { azureServiceHost, parseAzureLocation } from './azure/location.js';

export interface FileIdentity {
  storage: string;
  path: string;
}

export function fileIdentityKey(file: FileIdentity): string {
  return JSON.stringify([file.storage, file.path]);
}

export function remoteFileIdentity(
  location: string,
): FileIdentity | undefined {
  const azure = parseAzureLocation(location);
  if (azure) {
    return {
      storage: 'azure:' + azureServiceHost(azure.host) + '/' + azure.container,
      path: '/' + azure.name,
    };
  }
  const uri =
    /^([a-z][a-z\d+.-]*):\/\/([^/?#]+)(\/[^?#]*)?(?:[?#].*)?$/is.exec(location);
  const [, scheme, authority, path = '/'] = uri ?? [];
  if (scheme && authority) {
    return {
      storage: scheme.toLowerCase().replace(/^s3[an]$/, 's3') + ':' + authority,
      path,
    };
  }
}

export function remoteObjectIdentity(
  location: string,
): FileIdentity | undefined {
  if (!/^(?:s3[an]?|gs|abfss?|wasbs?):\/\//i.test(location)) {
    return;
  }
  const identity = remoteFileIdentity(location);
  if (identity && identity.path !== '/') {
    return identity;
  }
}

/** Keeps the literal object name and the key format used by cleanup jobs. */
export function remoteObjectKey(location: string): string | undefined {
  const identity = remoteObjectIdentity(location);
  return identity && fileIdentityKey(identity);
}

export function cleanupFileKey(location: string): string {
  return remoteObjectKey(location) ?? location;
}
