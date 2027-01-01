import { localArtifact, ownedName } from './coordination.js';
import { METADATA_COMPRESSION_CODEC } from '../properties.js';
import { randomUuid } from '../../runtime/random.js';
import fs, { readFile, readdir, rename } from 'node:fs/promises';
import { basename, dirname, isAbsolute, join, resolve } from 'node:path';
import { gzipSync } from 'node:zlib';
import { IcebergError, hasErrorCode } from '../../errors.js';
import { localPath } from '../../io/local/path.js';
import { checkWriteLimit } from '../../io/read/limits.js';
import { maxGzipMetadataBytes } from '../../metadata/gzip.js';
import { localFileLocation } from '../../metadata/location.js';
import { parseMetadata } from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';

export async function syncLocalDirectory(
  directory: string,
  firstCreated?: string,
): Promise<void> {
  // Node does not expose directory handles suitable for fsync on Windows.
  if (process.platform === 'win32') {
    return;
  }
  const last =
    firstCreated === undefined
      ? resolve(directory)
      : dirname(resolve(firstCreated));
  for (let path = resolve(directory); ; path = dirname(path)) {
    const handle = await fs.open(path, 'r');
    try {
      await handle.sync();
    } finally {
      await handle.close();
    }
    if (path === last) {
      return;
    }
  }
}

export type MetadataCodec = 'none' | 'gzip';
export interface MetadataIdentity {
  ino: bigint;
  dev: bigint;
  birthtimeNs: bigint;
  mtimeNs: bigint;
  size: bigint;
}
export interface LocalMetadata {
  version: number;
  path: string;
  identity?: MetadataIdentity;
}
export function metadataCodec(
  properties: Readonly<Record<string, string>> = {},
): MetadataCodec {
  const value = properties[METADATA_COMPRESSION_CODEC] ?? 'none';
  const codec = value.toLowerCase();
  if (codec !== 'none' && codec !== 'gzip') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid metadata compression codec ${value}`,
    );
  }
  return codec;
}

export function encodeMetadataFile(
  contents: string,
  codec: MetadataCodec,
): Buffer {
  if (codec === 'none') {
    return Buffer.from(contents + '\n');
  }
  checkWriteLimit(
    Buffer.byteLength(contents) + 1, maxGzipMetadataBytes, 'Gzip metadata size',
  );
  return gzipSync(Buffer.from(contents + '\n'));
}

export function metadataCleanupEnabled(metadata: TableMetadata): boolean {
  return (
    metadata.properties?.[
      'write.metadata.delete-after-commit.enabled'
    ]?.toLowerCase() === 'true'
  );
}

const metadataName =
  /^v([1-9]\d*)(?:\.gz\.metadata\.json|\.metadata\.json(?:\.gz)?)$/;
const claimName = /^\.v([1-9]\d*)\.metadata\.commit$/;
const publicationName = /^\.v([1-9]\d*)\.[a-f\d-]+\.metadata\.publish$/;

export function metadataPath(
  directory: string,
  version: number,
  codec: MetadataCodec,
): string {
  return join(
    directory,
    `v${version}${codec === 'gzip' ? '.gz' : ''}.metadata.json`,
  );
}

export function claimPath(directory: string, version: number): string {
  return join(directory, `.v${version}.metadata.commit`);
}

export async function removeFile(path: string): Promise<boolean> {
  try {
    await fs.unlink(path);
    return true;
  } catch (error) {
    return hasErrorCode(error, 'ENOENT');
  }
}

export async function writeStaged(
  path: string,
  bytes: Uint8Array,
  signal?: AbortSignal,
  syncFiles = true,
): Promise<void> {
  signal?.throwIfAborted();
  const output = await fs.open(path, 'wx');
  try {
    try {
      await output.writeFile(bytes, signal ? { signal } : undefined);
      if (syncFiles) {
        await output.sync();
      }
      signal?.throwIfAborted();
    } finally {
      await output.close();
    }
  } catch (error) {
    await removeFile(path);
    throw error;
  }
}

export async function listMetadata(
  directory: string,
): Promise<{ published?: LocalMetadata; claimed: number; copies: string[] }> {
  let names: string[];
  try {
    names = await readdir(directory);
  } catch (error) {
    if (hasErrorCode(error, 'ENOENT')) {
      return { claimed: 0, copies: [] };
    }
    throw error;
  }
  let published: LocalMetadata | undefined;
  let claimed = 0;
  let ambiguous = false;
  const copies: string[] = [];
  for (const name of names) {
    // Claims are separate hard links and remain recoverable after a crash.
    if (name.startsWith('.') && localArtifact(name)?.abandoned) {
      await removeFile(join(directory, name));
      continue;
    }
    if (publicationName.test(name)) {
      copies.push(name);
    }
    const file = metadataName.exec(name);
    const match = file ?? claimName.exec(name);
    if (!match) {
      continue;
    }
    const version = Number(match[1]);
    if (!Number.isSafeInteger(version)) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Invalid metadata version ${match[1]}`,
      );
    }
    if (!file) {
      claimed = Math.max(claimed, version);
    } else if (!published || version > published.version) {
      published = { version, path: join(directory, name) };
      ambiguous = false;
    } else if (version === published.version) {
      ambiguous = true;
    }
  }
  if (ambiguous && published) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Ambiguous metadata files for version ${published.version}`,
    );
  }
  return published ? { published, claimed, copies } : { claimed, copies };
}

export async function updateVersionHint(
  directory: string,
  version: number,
  syncFiles: boolean,
): Promise<{ ready: boolean; copies: string[] }> {
  const hint = join(directory, ownedName(randomUuid()) + '.hint.tmp');
  const pointer = join(directory, 'version-hint.text');
  try {
    const bytes = Buffer.from(String(version));
    await writeStaged(hint, bytes, undefined, syncFiles);
    await rename(hint, pointer);
    const { published, copies } = await listMetadata(directory);
    if (published?.version === version) {
      return { ready: true, copies };
    }
  } catch {
    await removeFile(hint);
  }
  // Java can discover the latest version when there is no hint.
  const ready = await removeFile(pointer);
  const { copies } = await listMetadata(directory);
  return { ready, copies };
}

function earlierMetadata(
  directory: string,
  location: string,
  version: number,
): LocalMetadata | undefined {
  try {
    const path = localPath(location);
    if (!isAbsolute(path)) {
      return;
    }
    const candidate = resolve(path);
    const name =
      dirname(candidate) === directory &&
      metadataName.exec(basename(candidate));
    if (name && Number(name[1]) < version) {
      return { path: candidate, version: Number(name[1]) };
    }
  } catch {
    // The history can contain locations managed by another catalog.
  }
}

export async function removeOldMetadata(
  directory: string,
  published: LocalMetadata,
  known?: TableMetadata,
): Promise<void> {
  try {
    const options = { tableLocation: localFileLocation(dirname(directory)) };
    const metadata =
      known ?? parseMetadata(await readFile(published.path), options);
    if (!metadataCleanupEnabled(metadata)) {
      return;
    }
    const history = metadata['metadata-log'] ?? [];
    const previousLocation = history.at(-1)?.['metadata-file'];
    const previousFile =
      previousLocation &&
      earlierMetadata(directory, previousLocation, published.version);
    if (!previousFile || previousFile.version !== published.version - 1) {
      return;
    }
    const previous = parseMetadata(await readFile(previousFile.path), options);
    if (previous['table-uuid'] !== metadata['table-uuid']) {
      return;
    }
    const retained = new Set(
      history.map(
        (entry) =>
          earlierMetadata(directory, entry['metadata-file'], published.version)
            ?.path,
      ),
    );
    for (const entry of previous['metadata-log'] ?? []) {
      const path = earlierMetadata(
        directory,
        entry['metadata-file'],
        previousFile.version,
      )?.path;
      if (path && !retained.has(path)) {
        await removeFile(path);
      }
    }
  } catch {
    // Metadata cleanup is best effort after publication.
  }
}

export async function removePublicationCopies(
  directory: string,
  names: string[],
  version: number,
): Promise<boolean> {
  const removed = await Promise.all(
    names.map((name) => {
      const copy = publicationName.exec(name);
      return !copy || Number(copy[1]) > version
        ? true
        : removeFile(join(directory, name));
    }),
  );
  return removed.every(Boolean);
}

/** Numbered local metadata files present at inspection time, including untracked history. */
export async function inspectMetadataFiles(directory: string) {
  const versions: number[] = [];
  let bytes = 0;
  for (const name of await readdir(directory)) {
    const match = metadataName.exec(name);
    if (!match) continue;
    try {
      const file = await fs.lstat(join(directory, name));
      if (file.isFile()) {
        versions.push(Number(match[1]));
        bytes += file.size;
      }
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) throw error;
    }
  }
  versions.sort((a, b) => a - b);
  return { fileCount: versions.length, bytes, versions };
}
