import type { IcebergRestStorageCredentialContext } from './types.js';
import { catalogError } from '../errors.js';
import { isStringArray } from '../../metadata/schema/values.js';
import { resolveSetting } from './setting.js';
import type { ContextSetting } from './setting.js';

export { resolveSetting as resolveCredentialSetting } from './setting.js';

export { isStringArray };

export type StorageCredentialSetting<Value> = ContextSetting<
  IcebergRestStorageCredentialContext,
  Value
>;

export type StorageCredentialAccess = 'read-only' | 'read-write';

export type StorageCredentialLocations = (
  context: IcebergRestStorageCredentialContext,
) => readonly string[] | Promise<readonly string[]>;

export function uniqueStorageScopes<Scope>(
  locations: readonly string[],
  createScope: (location: string) => Scope,
  scopeKey: (scope: Scope) => string,
  emptyLocationsError: string,
): Scope[] {
  if (!isStringArray(locations) || locations.length === 0) {
    throw catalogError('INVALID_ARGUMENT', emptyLocationsError);
  }
  const scopes = new Map<string, Scope>();
  for (const location of locations) {
    const scope = createScope(location);
    scopes.set(scopeKey(scope), scope);
  }
  return [...scopes.values()];
}

export function requestedVendedCredentials(request: Request): boolean {
  const mechanisms = request.headers.get('x-iceberg-access-delegation');
  return mechanisms?.split(',').some(
    (mechanism) => mechanism.trim().toLowerCase() === 'vended-credentials',
  ) ?? false;
}

export function shouldIssueStorageCredentials(request: Request): boolean {
  return requestedVendedCredentials(request) ||
    isCredentialRefreshRequest(request);
}

export function isCredentialRefreshRequest(request: Request): boolean {
  if (request.method !== 'GET') {
    return false;
  }
  const pathname = new URL(request.url).pathname.replace(/\/+$/u, '');
  let parts: string[];
  try {
    parts = pathname.split('/').slice(1).map((part) =>
      decodeURIComponent(part.replaceAll('+', '%20'))
    );
  } catch {
    return false;
  }
  return parts.length >= 6 && parts.at(-5) === 'namespaces' &&
    !!parts.at(-4) && parts.at(-3) === 'tables' && !!parts.at(-2) &&
    parts.at(-1) === 'credentials';
}

export async function resolveStorageCredentialAccess(
  setting: StorageCredentialSetting<unknown> | undefined,
  context: IcebergRestStorageCredentialContext,
  invalidAccessMessage: string,
): Promise<StorageCredentialAccess> {
  const requestedAccess = setting === undefined
    ? 'read-write'
    : await resolveSetting(setting, context);
  if (
    requestedAccess !== 'read-only' && requestedAccess !== 'read-write'
  ) {
    throw catalogError('INVALID_ARGUMENT', invalidAccessMessage);
  }
  return context.access === 'read-only' ? 'read-only' : requestedAccess;
}

export async function resolveStorageCredentialLocations(
  resolver: StorageCredentialLocations | undefined,
  context: IcebergRestStorageCredentialContext,
): Promise<readonly string[]> {
  return resolver === undefined
    ? [context.metadata.location]
    : await resolver(context);
}
