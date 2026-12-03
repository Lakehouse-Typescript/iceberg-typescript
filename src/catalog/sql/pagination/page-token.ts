import { catalogError } from '../../errors.js';

export interface CatalogPageRequest {
  pageToken: string;
  pageSize: number;
  signal?: AbortSignal;
}

export function decodeCatalogPageToken(
  token: string,
  scope: string,
): string | undefined {
  if (token === '') {
    return;
  }
  let payload: unknown;
  let decoded: string;
  try {
    decoded = Buffer.from(token, 'base64url').toString('utf8');
    payload = JSON.parse(decoded);
  } catch (cause) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid page token', { cause },
    );
  }
  if (Buffer.from(decoded).toString('base64url') !== token) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid page token');
  }
  if (
    !Array.isArray(payload) || payload.length !== 2 ||
    payload[0] !== scope || typeof payload[1] !== 'string' ||
    payload[1].length === 0
  ) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid page token');
  }
  return payload[1];
}

function encodeCatalogPageToken(scope: string, cursor: string): string {
  return Buffer.from(JSON.stringify([scope, cursor])).toString('base64url');
}

export function catalogPage<Value>(
  rows: readonly Value[],
  pageSize: number,
  scope: string,
  cursor: (value: Value) => string,
): { values: readonly Value[]; nextPageToken: string | null } {
  const hasMore = rows.length > pageSize;
  const values = rows.slice(0, pageSize);
  const last = values.at(-1);
  return {
    values,
    nextPageToken: hasMore && last !== undefined
      ? encodeCatalogPageToken(scope, cursor(last))
      : null,
  };
}
