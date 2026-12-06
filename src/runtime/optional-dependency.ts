import { missingDependency } from '../errors.js';

export async function loadOptionalDependency<Value>(
  name: string,
  load: () => Promise<Value>,
): Promise<Value> {
  try {
    return await load();
  } catch (error) {
    throw missingDependency(error, name);
  }
}

export function createOptionalDependencyLoader<Value>(
  name: string,
  load: () => Promise<Value>,
  { retryOnFailure = false }: { retryOnFailure?: boolean } = {},
): () => Promise<Value> {
  let loading: Promise<Value> | undefined;
  return () => {
    const current = loading ??= loadOptionalDependency(name, load);
    if (!retryOnFailure) {
      return current;
    }
    return current.catch((error: unknown) => {
      if (loading === current) {
        loading = undefined;
      }
      throw error;
    });
  };
}
