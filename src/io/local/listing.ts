import type { BigIntStats } from 'node:fs';
import { lstatSync, realpathSync, unlinkSync } from 'node:fs';
import { lstat, opendir, realpath } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { literalHadoopPath } from '../locations/data-location.js';
import type { ListedFile } from '../files/file-io.js';
import type { FileVersion } from '../files/file-version.js';
import { isMissingFile, localPath, readLocal } from './path.js';

function fileVersion(stats: BigIntStats): string {
  return `${stats.dev}/${stats.ino}/${stats.size}/${stats.mtimeNs}/${stats
    .ctimeNs}`;
}

export async function getLocalFileVersion(
  location: string,
  signal?: AbortSignal,
): Promise<FileVersion | undefined> {
  if (process.versions.deno) {
    return;
  }
  return readLocal(location, async (path) => {
    signal?.throwIfAborted();
    const stats = await lstat(path, { bigint: true });
    signal?.throwIfAborted();
    return stats.isFile()
      ? {
        version: fileVersion(stats),
        lastModifiedMs: Number(stats.mtimeMs),
      }
      : undefined;
  }).catch((error: unknown) => {
    if (isMissingFile(error)) {
      return undefined;
    }
    throw error;
  });
}

async function* listDirectory(
  path: string,
  signal?: AbortSignal,
  skipHidden = true,
): AsyncGenerator<ListedFile, void, unknown> {
  signal?.throwIfAborted();
  try {
    for await (const entry of await opendir(path)) {
      signal?.throwIfAborted();
      if (skipHidden && entry.name.startsWith('.')) {
        continue;
      }
      const child = join(path, entry.name);
      if (entry.isDirectory()) {
        if (
          (await realpath(child).catch((error: unknown) => {
            if (!isMissingFile(error)) {
              throw error;
            }
          })) === child
        ) {
          yield* listDirectory(child, signal, skipHidden);
        }
      } else if (entry.isFile()) {
        const stats = await lstat(child, { bigint: true }).catch(
          (error: unknown) => {
            if (!isMissingFile(error)) {
              throw error;
            }
          },
        );
        if (stats?.isFile()) {
          yield {
            path: pathToFileURL(child).href,
            lastModifiedMs: Number(stats.mtimeMs),
            ...(!process.versions.deno && { version: fileVersion(stats) }),
          };
        }
      }
    }
  } catch (error) {
    if (!isMissingFile(error)) {
      throw error;
    }
  }
}

export async function* listLocalFiles(
  location: string,
  signal?: AbortSignal,
): AsyncGenerator<ListedFile, void, unknown> {
  yield* listLocalFilesWithHiddenFilter(location, signal, true);
}

export async function* listLocalFilesIncludingHidden(
  location: string,
  signal?: AbortSignal,
): AsyncGenerator<ListedFile, void, unknown> {
  yield* listLocalFilesWithHiddenFilter(location, signal, false);
}

async function* listLocalFilesWithHiddenFilter(
  location: string,
  signal: AbortSignal | undefined,
  skipHidden: boolean,
): AsyncGenerator<ListedFile, void, unknown> {
  signal?.throwIfAborted();
  const path = await readLocal(location, (name) => realpath(name)).catch(
    (error: unknown) => {
      if (!isMissingFile(error)) {
        throw error;
      }
    },
  );
  if (path !== undefined) {
    yield* listDirectory(path, signal, skipHidden);
  }
}

export async function deleteUnchangedLocalFile(
  file: ListedFile,
  signal?: AbortSignal,
): Promise<boolean> {
  signal?.throwIfAborted();
  const path = resolve(literalHadoopPath(file.path) ?? localPath(file.path));
  try {
    const stats = lstatSync(path, { bigint: true });
    if (
      !stats.isFile() ||
      fileVersion(stats) !== file.version ||
      realpathSync(path) !== path
    ) {
      return false;
    }
    unlinkSync(path);
    return true;
  } catch (error) {
    if (isMissingFile(error)) {
      return false;
    }
    throw error;
  }
}
