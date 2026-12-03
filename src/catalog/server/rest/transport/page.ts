import { catalogError } from '../../../errors.js';
import { maxCatalogPageSize } from '../../../listing.js';

export const maxPageSize = maxCatalogPageSize;

export function pageRequest(
  url: URL,
  defaultSize: number,
): { pageToken: string; pageSize: number } | undefined {
  const rawSize = url.searchParams.get('pageSize');
  const size = rawSize === null ? defaultSize : Number(rawSize);
  if (!Number.isSafeInteger(size) || size < 1 || size > maxPageSize) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid page size');
  }
  const pageToken = url.searchParams.get('pageToken');
  return pageToken === null ? undefined : { pageToken, pageSize: size };
}

export function page<Value>(
  values: readonly Value[],
  url: URL,
  defaultSize: number,
): { values: readonly Value[]; nextPageToken: string | null } {
  const request = pageRequest(url, defaultSize);
  if (request === undefined) {
    return { values, nextPageToken: null };
  }
  const token = request.pageToken === '' ? '0' : request.pageToken;
  if (!/^\d+$/.test(token)) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid page token');
  }
  const offset = Number(token);
  if (!Number.isSafeInteger(offset) || offset > values.length) {
    throw catalogError('INVALID_ARGUMENT', 'Invalid page token');
  }
  const end = Math.min(offset + request.pageSize, values.length);
  return {
    values: values.slice(offset, end),
    nextPageToken: end < values.length ? String(end) : null,
  };
}
