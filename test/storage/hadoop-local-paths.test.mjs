import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  normalizeStorageLocation, storageLocationsOverlap,
} from '../../dist/entrypoints/server.js';
import {
  dataFileLocation, resolveFileLocation,
} from '../../dist/write/append/locations.js';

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

test('keeps URL objects distinct from literal metadata strings', () => {
  const url = new URL('file:///tmp/a%20b');
  assert.equal(normalizeStorageLocation(url)?.path, '/tmp/a b');
  assert.equal(normalizeStorageLocation(url.href)?.path, '/tmp/a%20b');
  assert.equal(normalizeStorageLocation('file:/tmp/a%20b')?.path, '/tmp/a%20b');
  assert.equal(storageLocationsOverlap(url.href, 'file:///tmp/a b'), false);
});

test('reads and writes literal file locations without decoding', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-literal-path-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const location = 'file://' + root + '/a%20b';
  await writeFile(join(root, 'a b'), 'decoded');
  const read = async (path) =>
    Buffer.from(await localFileIO.read(path)).toString();
  await assert.rejects(read(location), { code: 'ENOENT' });
  await assert.rejects(resolveFileLocation(
    localFileIO, dataFileLocation(location),
  ), { code: 'ENOENT' });
  await localFileIO.write(location, Buffer.from('literal'));
  const resolved = await resolveFileLocation(
    localFileIO, dataFileLocation(location),
  );
  assert.equal(resolved.path, location);
  assert.equal(await readFile(join(root, 'a%20b'), 'utf8'), 'literal');
  assert.equal(await read(location), 'literal');

  const files = await Array.fromAsync(localFileIO.listFiles('file://' + root));
  assert.equal(files.length, 2);
  assert.deepEqual(
    (await Promise.all(files.map(({ path }) => localFileIO.read(path))))
      .map((bytes) => Buffer.from(bytes).toString()).sort(),
    ['decoded', 'literal'],
  );
  await localFileIO.delete(location);
  await assert.rejects(read(location), { code: 'ENOENT' });
  await assert.rejects(localFileIO.delete(location), { code: 'ENOENT' });
  assert.equal(await readFile(join(root, 'a b'), 'utf8'), 'decoded');
  await mkdir(join(root, 'folder name'));
  await writeFile(join(root, 'folder name', 'keep'), 'safe');
  await mkdir(join(root, 'folder%20name'));
  await writeFile(join(root, 'folder%20name', 'remove'), 'literal');
  await localFileIO.deletePrefix('file://' + root + '/folder%20name');
  await localFileIO.deletePrefix('file://' + root + '/folder%20name');
  assert.equal(
    await readFile(join(root, 'folder name', 'keep'), 'utf8'), 'safe',
  );
  await localFileIO.deletePrefix('file://' + root + '/folder name');
  await assert.rejects(readFile(join(root, 'folder name')), { code: 'ENOENT' });
});
