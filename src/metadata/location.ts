import { isAbsolute, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { IcebergError } from '../errors.js';

const uriScheme = /^[a-z][a-z\d+.-]*:/i;
const navigationSegment = /(?:^|[/\\])(?:\.|%2e){1,2}(?=[/\\]|$)/i;
export const externalTableLocation = Symbol('externalTableLocation');

function nativeHadoopPath(path: string): string {
  return sep === '\\'
    ? path.replace(/^\/(?=[a-z]:\/)/i, '').replaceAll('/', '\\')
    : path;
}

export function literalHadoopPath(location: string): string | undefined {
  if (!/^file:\/(?!\/)/i.test(location)) {
    return;
  }
  return nativeHadoopPath(location.slice('file:'.length));
}

export function literalLocalFilePath(location: string): string | undefined {
  const hadoop = literalHadoopPath(location);
  if (hadoop !== undefined) {
    return hadoop;
  }
  if (/^file:\/\/\//i.test(location)) {
    return nativeHadoopPath(location.slice('file://'.length));
  }
}

export function localFileLocation(path: string): string {
  const url = pathToFileURL(path);
  const pathname = sep === '\\' ? '/' + path.replaceAll('\\', '/') : path;
  // Hadoop Path(String) interprets percent escapes as literal characters.
  return url.host || url.pathname === pathname ? url.href : 'file:' + pathname;
}

export function metadataLocationString(location: string | URL): string {
  if (!(location instanceof URL)) {
    return location;
  }
  return location.protocol === 'file:'
    ? localFileLocation(fileURLToPath(location)) : location.href;
}

export function hasLocationScheme(location: string): boolean {
  return uriScheme.test(location);
}

export function legacyPathPrefix(location: string): string {
  const hadoop = /^(?:hdfs|viewfs|webhdfs|swebhdfs):(?:\/\/[^/]+)?/i;
  return hadoop.exec(location)?.[0] ?? 'file:';
}

export function legacyAbsoluteMetadataPath(
  path: string,
  prefix = 'file:',
): string {
  // Keep Hadoop paths literal, including partition names with percent escapes.
  return isAbsolute(path) ? prefix + path : path;
}

export function qualifiedMetadataPath(path: string): string {
  const qualified = isAbsolute(path) ? localFileLocation(path) : path;
  if (!/^[a-z][a-z\d+.-]*:\//i.test(qualified) || qualified.includes('\0')) {
    throw new IcebergError(
      'INVALID_ARGUMENT', `Expected an absolute Iceberg location: ${path}`,
    );
  }
  return qualified;
}

export function bareLegacyMetadataPath(
  path: string,
  legacy: true | string,
): string | undefined {
  const prefix = legacy === true ? 'file:' : legacy;
  if (prefix === 'file:') {
    return literalHadoopPath(path);
  }
  if (path.startsWith(prefix + '/')) {
    return path.slice(prefix.length);
  }
}

export function resolveMetadataPath(
  tableLocation: string,
  path: string,
): string {
  if (hasLocationScheme(path)) {
    return path;
  }
  validateMetadataPath(path);
  return `${tableLocation}/${path}`;
}

export function validateMetadataPath(
  path: string, code: 'INVALID_METADATA' | 'INVALID_ARGUMENT' =
    'INVALID_METADATA',
): void {
  if (!hasLocationScheme(path) && navigationSegment.test(path)) {
    throw new IcebergError(
      code, `Unsupported relative metadata path ${path}`,
    );
  }
}

export function relativizeMetadataPath(
  tableLocation: string,
  path: string,
): string {
  const absolute = legacyAbsoluteMetadataPath(path);
  validateMetadataPath(absolute, 'INVALID_ARGUMENT');
  const prefix = `${tableLocation}/`;
  const relativeOrAbsolute = (relative: string) =>
    !relative || hasLocationScheme(relative) || navigationSegment.test(relative)
      ? absolute
      : relative;
  if (absolute.startsWith(prefix)) {
    return relativeOrAbsolute(absolute.slice(prefix.length));
  }
  return absolute;
}

export function retainedMetadataPath(
  tableLocation: string,
  path: string,
): string {
  const absolute = legacyAbsoluteMetadataPath(path);
  const relative = relativizeMetadataPath(tableLocation, absolute);
  // Legacy delete records and vectors can depend on the exact spelling of a
  // data path.
  return resolveMetadataPath(tableLocation, relative) === absolute
    ? relative
    : absolute;
}

export function storageEndpoint(value: string | URL, service: string): URL {
  return httpBaseEndpoint(value, `Invalid ${service} endpoint`);
}

export function httpBaseEndpoint(value: string | URL, message: string): URL {
  const url = new URL(value);
  if (
    (url.protocol !== 'https:' && url.protocol !== 'http:') ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  ) {
    throw new IcebergError('INVALID_ARGUMENT', message);
  }
  if (!url.pathname.endsWith('/')) {
    url.pathname += '/';
  }
  return url;
}
