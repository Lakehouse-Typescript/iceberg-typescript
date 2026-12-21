import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { normalizeStorageLocation } from '../../dist/entrypoints/server.js';

test('uses literal Hadoop paths for file strings throughout local I/O', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-hadoop-path-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const base = pathToFileURL(root).href;
  const name = 'tenant=%2F%E2%98%83%20x.parquet';
  const location = base + '/' + name;
  const physical = join(root, name);
  await localFileIO.write(location, Buffer.from('literal'));
  assert.equal(await readFile(physical, 'utf8'), 'literal');
  assert.equal(
    Buffer.from(await localFileIO.read(location)).toString(), 'literal',
  );
  const files = await Array.fromAsync(localFileIO.listFiles(base));
  assert.equal(files.length, 1);
  assert.equal(Buffer.from(await localFileIO.read(files[0].path)).toString(),
    'literal');
  await localFileIO.delete(location);
  await assert.rejects(readFile(physical), { code: 'ENOENT' });
});

test('keeps explicit file URLs distinct from Hadoop path strings', () => {
  const url = new URL('file:///tmp/a%20b');
  assert.equal(normalizeStorageLocation(url)?.path, '/tmp/a b');
  assert.equal(normalizeStorageLocation(url.href)?.path, '/tmp/a b');
  assert.equal(normalizeStorageLocation('file:/tmp/a%20b')?.path, '/tmp/a%20b');
});
