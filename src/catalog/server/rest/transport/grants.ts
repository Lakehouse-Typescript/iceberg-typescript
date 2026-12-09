import { catalogError } from '../../../errors.js';
import type { RestServerContext } from '../../types.js';

export function catalogHandlesGrantMutations(
  context: RestServerContext,
): boolean {
  const mode = context.options.resourceGrantMutationMode;
  const authorize = context.options.authorize;
  const hasGrantMutations =
    typeof authorize?.removeResourceGrants === 'function' ||
    typeof authorize?.renameResourceGrants === 'function';
  if (mode === 'authorizer' || !hasGrantMutations) {
    return false;
  }
  if (context.catalog.supportsAtomicResourceGrantMutations === true) {
    return true;
  }
  if (mode === 'catalog') {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'Catalog does not support atomic resource grant mutations',
    );
  }
  return false;
}
