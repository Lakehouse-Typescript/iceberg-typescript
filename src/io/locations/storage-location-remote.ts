import {
  azureServiceHost,
  parseAzureLocation,
} from '../azure/location.js';

export interface NormalizedRemoteStorageLocation {
  readonly kind: 'remote';
  readonly storage: string;
  readonly path: string;
  readonly containmentPath: string;
  readonly canonicalLocation: string;
  readonly canonicalOrigin: string;
  readonly origin: string;
  readonly indexOrigins: readonly string[];
  readonly hasEncodedParentSegment: boolean;
}

const uriScheme = /^[a-z][a-z\d+.-]*:/iu;

export function normalizeRemoteStorageLocation(
  input: string | URL,
): NormalizedRemoteStorageLocation | undefined {
  const source = input instanceof URL ? input.href : input;
  if (!uriScheme.test(source) || /^file:/iu.test(source)) {
    return;
  }

  const azure = parseAzureLocation(source);
  if (/^(?:abfss?|wasbs?):/iu.test(source) && !azure) {
    return;
  }
  if (azure) {
    const match = /^(abfss?|wasbs?):\/\/([^/]+)(\/[^?#]*)?/iu.exec(source);
    if (!match) {
      return;
    }
    const protocol = match[1]?.toLowerCase();
    const authority = match[2];
    const path = match[3] ?? '/';
    if (!protocol || !authority) {
      return;
    }
    const host = azureServiceHost(azure.host).toLowerCase();
    const container = azure.container.toLowerCase();
    const storage = `azure:${host}/${container}`;
    const canonicalOrigin = `abfss://${container}@${host}`;
    const dfsHost = azureServiceHost(azure.host, 'dfs').toLowerCase();
    const authorities = new Set([
      `${container}@${host}`,
      `${container}@${dfsHost}`,
    ]);
    const indexOrigins = [...authorities].flatMap((value) =>
      ['abfss', 'abfs', 'wasbs', 'wasb'].map((scheme) =>
        `${scheme}://${value}`
      )
    );
    return {
      kind: 'remote',
      storage,
      path,
      containmentPath: trimOneTrailingSlash(collapseRepeatedSlashes(path)),
      canonicalLocation: canonicalOrigin + path,
      canonicalOrigin,
      origin: `${protocol}://${authority}`,
      indexOrigins,
      hasEncodedParentSegment: hasEncodedParentSegment(path),
    };
  }

  const match = /^([a-z][a-z\d+.-]*):\/\/([^/?#]*)(\/[^?#]*)?/iu.exec(
    source,
  );
  const scheme = match?.[1]?.toLowerCase();
  const authority = match?.[2];
  const path = match?.[3] ?? '/';
  if (!scheme || !authority) {
    return;
  }
  let parsed: URL;
  try {
    parsed = new URL(`${scheme}://${authority}/`);
  } catch {
    return;
  }
  const protocol = canonicalProtocol(scheme);
  const credentials = parsed.username || parsed.password
    ? `${parsed.username}${parsed.password ? `:${parsed.password}` : ''}@`
    : '';
  const host = parsed.host.toLowerCase();
  const canonicalAuthority = credentials + host;
  const storage = protocol + ':' + canonicalAuthority;
  const canonicalOrigin = `${protocol}://${canonicalAuthority}`;
  const origin = `${scheme}://${credentials}${host}`;
  let indexOrigins: string[];
  if (protocol === 's3') {
    indexOrigins = ['s3', 's3a', 's3n'].map((value) =>
      `${value}://${canonicalAuthority}`
    );
  } else if (protocol === 'gs') {
    indexOrigins = ['gs', 'gcs'].map((value) =>
      `${value}://${canonicalAuthority}`
    );
  } else {
    indexOrigins = [canonicalOrigin];
  }
  return {
    kind: 'remote',
    storage,
    path,
    containmentPath: trimOneTrailingSlash(collapseRepeatedSlashes(path)),
    canonicalLocation: canonicalOrigin + path,
    canonicalOrigin,
    origin,
    indexOrigins,
    hasEncodedParentSegment: hasEncodedParentSegment(path),
  };
}

function canonicalProtocol(scheme: string): string {
  if (/^s3[an]?$/iu.test(scheme)) {
    return 's3';
  }
  return scheme === 'gcs' ? 'gs' : scheme;
}

function trimOneTrailingSlash(path: string): string {
  if (path.length > 1 && path.endsWith('/')) {
    return path.slice(0, -1);
  }
  if (path === '/') {
    return '';
  }
  return path;
}

function collapseRepeatedSlashes(path: string): string {
  return path.replace(/\/{2,}/gu, '/');
}

export function hasEncodedParentSegment(path: string): boolean {
  let current = path;
  for (let pass = 0; pass < 8; pass += 1) {
    let decodedAny = false;
    const decoded = current.split(/[\\/]/u).map((segment) => {
      try {
        const value = decodeURIComponent(segment);
        decodedAny ||= value !== segment;
        if (value !== segment && value.split(/[\\/]/u).includes('..')) {
          decodedAny = true;
          return '..';
        }
        return value;
      } catch {
        return segment;
      }
    });
    if (decoded.includes('..')) {
      return true;
    }
    if (!decodedAny) {
      return false;
    }
    current = decoded.join('/');
  }
  return true;
}
