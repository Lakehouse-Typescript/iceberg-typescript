import { catalogError } from '../../errors.js';

export function assertCrossNamespaceRenameAllowed(
  crossNamespace: boolean,
  allowed: boolean,
): void {
  if (crossNamespace && !allowed) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Cross-namespace rename requires allowCrossNamespaceRegistration',
    );
  }
}
