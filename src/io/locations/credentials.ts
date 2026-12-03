import { IcebergError } from '../../errors.js';
import { array, object, string } from '../../metadata/index.js';
import type { StorageCredential } from '../../catalog/rest/types.js';

export function parseStorageCredentials(value: unknown): StorageCredential[] {
  return array(value, 'storage credentials').map((item) => {
    const credential = object(item, 'storage credential');
    const prefix = string(credential.prefix, 'storage credential prefix');
    if (!prefix) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Empty storage credential prefix',
      );
    }
    const config = Object.fromEntries(
      Object.entries(
        object(credential.config, 'storage credential config'),
      ).map(([key, value]) => [
        key,
        string(value, 'storage credential property'),
      ]),
    );
    return { prefix, config };
  });
}

export type StorageProperties = Readonly<Record<string, string>>;

export interface StorageBinding<Binding> {
  binding: Binding;
  scope: StorageProperties | undefined;
  generation: number;
  refreshable: boolean;
}

export async function withStorageCredentialRefresh<Binding, Result>(
  scopes: Pick<
    ReturnType<typeof storageCredentialScopes>, 'markRejected' | 'renew'
  >,
  get: (renew?: boolean) => Promise<StorageBinding<Binding>>,
  operation: (binding: Binding) => Promise<Result>,
  rejected: (error: unknown) => boolean,
  authScope?: string,
): Promise<Result> {
  const { binding, scope, generation, refreshable } = await get();
  try {
    return await operation(binding);
  } catch (error) {
    if (!refreshable || !rejected(error)) {
      throw error;
    }
    scopes.markRejected(scope, authScope);
    await scopes.renew(generation);
    return operation((await get(false)).binding);
  }
}

const storageSecrets = new Set([
  's3.access-key-id',
  's3.secret-access-key',
  's3.session-token',
  'gcs.oauth2.token',
  'adls.token',
]);

export function isStorageSecret(key: string): boolean {
  return storageSecrets.has(key) ||
    key.startsWith('adls.sas-token.') ||
    key.startsWith('adls.connection-string.');
}

export function storageCredentialScopes<Location>(
  initial: readonly StorageCredential[],
  load: () => Promise<StorageCredential[]>,
  prefixLength: (prefix: string, location: Location) => number,
  onRefresh?: () => void,
) {
  const vended = new Map(initial.map((item) => [item.prefix, item.config]));
  let initialLength = initial.length;
  const rejected = new WeakMap<StorageProperties, Set<string>>();
  let pending: Promise<void> | undefined;
  let generation = 0;
  function includeInitial(): void {
    while (initialLength < initial.length) {
      const item = initial[initialLength];
      if (item === undefined) {
        break;
      }
      initialLength += 1;
      vended.set(item.prefix, item.config);
    }
  }
  const longestMatch = (
    location: Location,
    isUsable?: (config: StorageProperties) => boolean,
  ): StorageProperties | undefined => {
    let selected: StorageProperties | undefined;
    let longest = -1;
    for (const [prefix, config] of vended) {
      const length = prefixLength(prefix, location);
      if (length >= 0 && length >= longest && (!isUsable || isUsable(config))) {
        selected = config;
        longest = length;
      }
    }
    return selected;
  };
  return {
    get generation() {
      return generation;
    },
    select(
      location: Location,
      isUsable: (config: StorageProperties) => boolean,
      authScope = '',
    ): StorageProperties | undefined {
      includeInitial();
      const selected = longestMatch(location);
      if (generation === 0 || !selected) {
        return selected;
      }
      // A refresh can return a usable credential with a broader prefix.
      const available = (config: StorageProperties) =>
        !rejected.get(config)?.has(authScope) && isUsable(config);
      return available(selected)
        ? selected
        : (longestMatch(location, available) ?? selected);
    },
    markRejected(config: StorageProperties | undefined, authScope = ''): void {
      if (!config) {
        return;
      }
      const scopes = rejected.get(config);
      if (scopes) {
        scopes.add(authScope);
      } else {
        rejected.set(config, new Set([authScope]));
      }
    },
    async renew(expected = generation): Promise<void> {
      if (expected !== generation) {
        return;
      }
      includeInitial();
      pending ??= load()
        .then((credentials) => {
          for (const item of credentials) {
            vended.delete(item.prefix);
            vended.set(item.prefix, item.config);
          }
          onRefresh?.();
          generation++;
        })
        .finally(() => {
          pending = undefined;
        });
      return pending;
    },
  };
}
