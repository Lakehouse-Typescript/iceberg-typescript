import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export async function temporaryDirectory(t, prefix) {
  const path = await mkdtemp(join(tmpdir(), prefix));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

export function traceFileRanges(io, file, reads) {
  return {
    ...io,
    readRange(path, offset, length) {
      if (path === file) {
        reads.push([offset, offset + BigInt(length)]);
      }
      return io.readRange(path, offset, length);
    },
  };
}
