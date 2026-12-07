import { RestCatalogError } from '../errors.js';

export async function dropTableIfPresent(
  request: () => Promise<unknown>,
): Promise<boolean> {
  try {
    await request();
    return true;
  } catch (error) {
    if (error instanceof RestCatalogError && error.status === 404 &&
      error.type === 'NoSuchTableException') {
      return false;
    }
    throw error;
  }
}
