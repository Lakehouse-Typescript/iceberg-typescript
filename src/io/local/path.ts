import { isMissingFile } from '../file-error.js';
import { IcebergError } from '../../errors.js';
import { statSync } from 'node:fs';
import { realpath } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { literalHadoopPath } from '../../metadata/location.js';

export function localPath(location: string | URL): string {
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
  if (!/^file:/i.test(location)) {
    return isAbsolute(location) ? [location] : [];
  }
  const literal = literalHadoopPath(location);
  try {
    const decoded = fileURLToPath(location);
    return literal !== undefined && literal !== decoded
      ? [literal, decoded]
      : [decoded];
  } catch {
    return literal === undefined ? [] : [literal];
  }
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

export { isMissingFile } from '../file-error.js';

export async function readLocal<T>(
  location: string,
  read: (path: string) => Promise<T>,
): Promise<T> {
  const literal = literalHadoopPath(location);
  if (literal === undefined) {
    return read(localPath(location));
  }
  try {
    return await read(literal);
  } catch (error) {
    if (!isMissingFile(error) || !literal.includes('%')) {
      throw error;
    }
    // A standard single-slash file URI may also refer to an existing file.
    let decoded: string;
    try {
      decoded = fileURLToPath(location);
    } catch {
      throw error;
    }
    if (decoded === literal) {
      throw error;
    }
    return read(decoded);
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
