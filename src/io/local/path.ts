import { isMissingFile, normalizeFileError } from '../files/file-error.js';
import { IcebergError } from '../../errors.js';
import { statSync } from 'node:fs';
import { realpath } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { literalHadoopPath } from '../../metadata/location.js';
import { normalizeStorageLocation } from '../locations/storage-location.js';

export function localPath(location: string | URL): string {
  const normalized = normalizeStorageLocation(location);
  if (normalized?.kind === 'local') {
    const path = normalized.localPaths[0];
    if (path !== undefined) {
      return path;
    }
  }
  if (location instanceof URL) {
    return fileURLToPath(location);
  }
  if (/^file:/i.test(location)) {
    return literalHadoopPath(location) ?? fileURLToPath(location);
  }
  if (isAbsolute(location)) {
    return location;
  }
  if (/^[a-z][a-z0-9+.-]*:/i.test(location)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `The local filesystem cannot read ${location}`,
    );
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Iceberg file locations must be absolute: ${location}`,
  );
}

export function localFilePaths(location: string): string[] {
  const normalized = normalizeStorageLocation(location);
  return normalized?.kind === 'local'
    ? [...normalized.localPaths]
    : [];
}

export function* localFileIdentities(
  location: string,
): Generator<string, void, unknown> {
  for (const path of localFilePaths(location)) {
    try {
      const stat = statSync(path, { bigint: true });
      if (stat.isFile()) {
        yield `${stat.dev}:${stat.ino}`;
      }
    } catch (error) {
      if (!isMissingFile(error)) {
        throw error;
      }
    }
  }
}

export { isMissingFile } from '../files/file-error.js';

export async function readLocal<T>(
  location: string,
  read: (path: string) => Promise<T>,
): Promise<T> {
  const readNormalized = async (path: string): Promise<T> => {
    try {
      return await read(path);
    } catch (error) {
      throw normalizeFileError(error);
    }
  };
  const normalized = normalizeStorageLocation(location);
  const [primary] = normalized?.kind === 'local'
    ? normalized.localPaths
    : [];
  if (primary === undefined) {
    return readNormalized(localPath(location));
  }
  try {
    return await read(primary);
  } catch (error) {
    const fallback = normalized?.localFallbackPath;
    if (!isMissingFile(error) || fallback === undefined) {
      throw normalizeFileError(error);
    }
    // A standard single-slash file URI may also refer to an existing file.
    return readNormalized(fallback);
  }
}

export async function localCleanupTarget(
  location: string,
): Promise<{ path: string; target: string } | undefined> {
  if (!isAbsolute(location) && !/^file:/i.test(location)) {
    return;
  }
  try {
    return await readLocal(location, async (name) => {
      const path = join(await realpath(dirname(name)), basename(name));
      return { path, target: await realpath(path) };
    });
  } catch (error) {
    if (!isMissingFile(error)) {
      throw error;
    }
  }
}
