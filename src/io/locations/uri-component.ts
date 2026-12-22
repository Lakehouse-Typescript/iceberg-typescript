import { IcebergError } from '../../errors.js';

export function encodeComponent(value: string): string {
  if (!value.isWellFormed()) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Invalid Unicode in path component',
    );
  }
  return encodeURIComponent(value).replace(
    /[!'()*]/g,
    (char) => '%' + char.charCodeAt(0).toString(16).toUpperCase(),
  );
}
