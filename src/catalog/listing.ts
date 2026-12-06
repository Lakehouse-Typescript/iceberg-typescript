import { catalogError } from './errors.js';
import { isValidPageSize } from './page-size.js';
import { awaitWithSignal } from '../runtime/abort.js';
import type { CatalogListOptions, Namespace } from './types.js';

export const defaultCatalogPageSize = 100;
export const maxCatalogPageSize = 10_000;

export interface CatalogListingPage<Value> {
  values: readonly Value[];
  nextPageToken: string | null;
}

export interface CatalogListingPageRequest {
  pageToken: string;
  pageSize: number;
  signal?: AbortSignal;
}

export function validateCatalogListOptions(
  options: CatalogListOptions = {},
  defaultPageSize?: number,
): { limit: number; pageSize: number | undefined; signal?: AbortSignal } {
  const limit = options.limit ?? Infinity;
  if (
    options.limit !== undefined &&
    (!Number.isSafeInteger(options.limit) || options.limit < 0)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'limit must be a non-negative safe integer',
    );
  }
  const pageSize = options.pageSize === undefined
    ? defaultPageSize
    : options.pageSize;
  if (
    pageSize !== undefined && !isValidPageSize(pageSize, maxCatalogPageSize)
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid page size',
    );
  }
  return {
    limit,
    pageSize,
    ...(options.signal !== undefined && { signal: options.signal }),
  };
}

export async function* iterateCatalogPages<Value>(
  getPage: (
    request: CatalogListingPageRequest,
  ) => CatalogListingPage<Value> | Promise<CatalogListingPage<Value>>,
  options: CatalogListOptions = {},
  defaultPageSize = defaultCatalogPageSize,
): AsyncGenerator<Value, void, unknown> {
  const normalized = validateCatalogListOptions(options, defaultPageSize);
  if (normalized.limit === 0) {
    return;
  }

  let pageToken = '';
  let count = 0;
  const seen = new Set([pageToken]);
  for (;;) {
    normalized.signal?.throwIfAborted();
    const basePageSize = normalized.pageSize ?? defaultCatalogPageSize;
    const pageSize = normalized.limit === Infinity
      ? basePageSize
      : Math.min(basePageSize, normalized.limit - count);
    const page = await getPage({
      pageToken,
      pageSize,
      ...(normalized.signal !== undefined && { signal: normalized.signal }),
    });
    for (const value of page.values) {
      normalized.signal?.throwIfAborted();
      if (count === normalized.limit) {
        return;
      }
      count++;
      yield value;
      if (count === normalized.limit) {
        return;
      }
    }
    if (page.nextPageToken === null) {
      return;
    }
    if (seen.has(page.nextPageToken)) {
      throw catalogError(
        'INVALID_RESPONSE', 'Catalog repeated a page token',
      );
    }
    pageToken = page.nextPageToken;
    seen.add(pageToken);
  }
}

export async function collectCatalogItems<Value>(
  items: AsyncIterable<Value, unknown, unknown>,
): Promise<Value[]> {
  const result: Value[] = [];
  for await (const item of items) {
    result.push(item);
  }
  return result;
}

export async function listCatalogItems<Value>(
  options: CatalogListOptions,
  loadAll: () => Value[] | Promise<Value[]>,
  loadPage: (
    request: CatalogListingPageRequest,
  ) => CatalogListingPage<Value> | Promise<CatalogListingPage<Value>>,
  beforeLoadAll?: () => void | Promise<void>,
): Promise<Value[]> {
  if (options.limit === undefined && options.pageSize === undefined) {
    options.signal?.throwIfAborted();
    await beforeLoadAll?.();
    return awaitWithSignal(Promise.resolve(loadAll()), options.signal);
  }
  return collectCatalogItems(iterateCatalogPages(loadPage, options));
}

export function immediateNamespaceChildren(
  parent: Namespace,
  parentName: string,
  names: readonly string[],
): Namespace[] {
  return [...new Set(
    names
      .filter((candidate) => candidate !== parentName)
      .map((candidate) =>
        candidate.split('.').slice(0, parent.length + 1).join('.'),
      ),
  )].map((child) => child.split('.'));
}
