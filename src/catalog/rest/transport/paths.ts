import { encodeComponent } from '../../../io/locations/uri-component.js';
import { catalogError } from '../../errors.js';
import { object, string } from '../../../metadata/index.js';
import { httpBaseEndpoint } from '../../../metadata/location.js';
import type { HttpMethod, Query } from './transport.js';

export function requestUrl(
  base: URL,
  path: string | URL,
  query: Query,
  referencedBy: string | undefined,
): URL {
  const url = new URL(path, base);
  for (const [key, value] of Object.entries(query)) {
    if (value !== undefined) {
      url.searchParams.set(key, value);
    }
  }
  if (referencedBy) {
    // Commas between view identifiers and escaped commas within one identifier
    // have distinct meanings.
    url.search += (url.search ? '&' : '?') + 'referenced-by=' + referencedBy;
  }
  return url;
}

export function restStringMap(
  value: unknown,
  label: string,
): Record<string, string> {
  return Object.fromEntries(
    Object.entries(object(value ?? {}, label))
      .filter(([, value]) => value != null)
      .map(([key, value]) => [key, string(value, key)]),
  );
}

export function catalogCreationProperties<
  Properties extends Record<string, string> | undefined,
>(
  config: Readonly<Record<string, string>>,
  object: 'table' | 'view',
  properties: Properties,
): Record<string, string> | Properties {
  const settings = Object.entries(config);
  const from = (prefix: string): [string, string][] =>
    settings
      .filter(([name]) => name.startsWith(prefix))
      .map(([name, value]) => [name.slice(prefix.length), value]);
  const defaults = from(`${object}-default.`);
  const overrides = from(`${object}-override.`);
  return defaults.length || overrides.length
    ? {
        ...Object.fromEntries(defaults),
        ...properties,
        ...Object.fromEntries(overrides),
      }
    : properties;
}

export function restPathSegment(value: string): string {
  if (!value || value === '.' || value === '..') {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Empty or relative REST path segment',
    );
  }
  return encodeComponent(value);
}

export function restPrefixSegment(segment: string): string {
  let value = segment;
  try {
    value = decodeURIComponent(segment);
  } catch {
    /* A literal percent sign is part of the prefix. */
  }
  return restPathSegment(value);
}

export function advertisesTableEndpoint(
  endpoints: readonly string[],
  method: HttpMethod,
  suffix: string,
): boolean {
  const path = '/namespaces/{namespace}/tables/{table}/' + suffix;
  return endpoints.some(
    (endpoint) => endpoint.startsWith(method + ' ') && endpoint.endsWith(path),
  );
}

export function restEndpoint(input: string | URL): URL {
  const url = httpBaseEndpoint(
    input, 'REST catalog URL must be an HTTP(S) base URL',
  );
  url.pathname = url.pathname.replaceAll('|', '%7C');
  return url;
}

export function secureAuthUrl(url: URL): boolean {
  return (
    url.protocol === 'https:' ||
    (url.protocol === 'http:' &&
      (url.hostname === 'localhost' ||
        url.hostname === '[::1]' ||
        /^127\.\d+\.\d+\.\d+$/.test(url.hostname)))
  );
}

