import { createRequire } from 'node:module';
import { readdir, unlink, writeFile } from 'node:fs/promises';
import { hostname } from 'node:os';
import { join } from 'node:path';
import { CommitConflictError } from '../../commit/errors.js';
import { hasErrorCode } from '../../errors.js';
import { randomUuid } from '../../runtime/random.js';

function hasHashFactory(
  value: unknown,
): value is Pick<typeof import('node:crypto'), 'createHash'> {
  return typeof value === 'object' && value !== null &&
    'createHash' in value && typeof value.createHash === 'function';
}

let host: string | undefined;
function localHost(): string {
  if (host === undefined) {
    try {
      // Metadata-only reads never need to identify a local writer.
      const crypto: unknown = createRequire(import.meta.url)('node:crypto');
      if (!hasHashFactory(crypto)) {
        return 'unknown';
      }
      host = crypto.createHash('sha256').update(hostname())
        .digest('hex').slice(0, 32);
    } catch {
      // Sandboxed runtimes may grant filesystem access only.
      host = 'unknown';
    }
  }
  return host;
}

export function ownedName(id: string): string {
  return `.iceberg.${localHost()}.${process.pid}.${id}`;
}

const owner = /^\.iceberg\.([\w-]+)\.([1-9]\d*)\.([\da-f-]{36})\.(.+)$/;
const uuid = /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/;

// Only the originating host can establish that the process exited. A paused
// owner, an inaccessible process or a reused PID keeps its protection.
function abandoned(machine: string, pid: number): boolean {
  if (machine === 'unknown' || machine !== localHost() || pid === process.pid) {
    return false;
  }
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    return hasErrorCode(error, 'ESRCH');
  }
}

export function localArtifact(name: string) {
  const match = owner.exec(name);
  if (!match) {
    return;
  }
  const [, machine, pid, id, kind] = match;
  if (machine && id && uuid.test(id) && (
    kind === 'import' || kind === 'cleanup' ||
    kind === 'metadata.tmp' || kind === 'hint.tmp'
  )) {
    return { kind, abandoned: abandoned(machine, Number(pid)) };
  }
}

type Operation = 'import' | 'cleanup';

// Announce before observing the other side. If both overlap, at least one
// sees the other and backs out. Unique names let a survivor reclaim a dead
// owner's marker without ever unlinking a successor's marker.
export async function coordinateLocalFiles<T>(
  directory: string,
  operation: Operation,
  work: () => Promise<T>,
): Promise<T> {
  const opposite = operation === 'import' ? 'cleanup' : 'import';
  const marker = join(directory, ownedName(randomUuid()) + '.' + operation);
  await writeFile(marker, '', { flag: 'wx' });
  try {
    for (const name of await readdir(directory)) {
      if (!name.endsWith('.' + opposite)) {
        continue;
      }
      const artifact = localArtifact(name);
      if (artifact?.kind !== opposite) {
        continue;
      }
      if (artifact.abandoned) {
        await unlink(join(directory, name)).catch(() => {});
      } else {
        throw new CommitConflictError(
          'Concurrent local file import and orphan cleanup',
        );
      }
    }
    return await work();
  } finally {
    await unlink(marker).catch(() => {});
  }
}
