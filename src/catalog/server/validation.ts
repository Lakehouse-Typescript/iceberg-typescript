import { catalogError } from '../errors.js';

export function validateNonEmptyCatalogId(
  catalogId: string,
  message: string,
): void {
  if (typeof catalogId !== 'string' || !catalogId.trim()) {
    throw catalogError('INVALID_ARGUMENT', message);
  }
}
