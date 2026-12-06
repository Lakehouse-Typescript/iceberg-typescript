import { catalogError } from '../../errors.js';

export function validatedNamespacePropertyRemovals(
  updates: readonly (readonly [string, string])[],
  removals: readonly string[] | undefined,
  catalog: 'SQLite' | 'PostgreSQL',
): string[] {
  const uniqueRemovals = [...new Set(removals ?? [])];
  if (uniqueRemovals.includes('exists')) {
    throw catalogError(
      'INVALID_ARGUMENT',
      `Cannot remove the ${catalog} namespace existence property`,
    );
  }
  const removedKeys = new Set(uniqueRemovals);
  if (updates.some(([key]) => removedKeys.has(key))) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'A namespace property cannot be updated and removed together',
    );
  }
  return uniqueRemovals;
}
