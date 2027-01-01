import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { basename, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { evalArgs } from '../runtime/helpers.mjs';
import {
  cleanupProperty,
  codecProperty,
  create,
  execute,
  library,
  limitProperty,
  versions,
} from './local-metadata-fixture.mjs';

test(
  'removes only tracked metadata when cleanup is enabled and keeps snapshots readable',
  async (t) => {
    let table = await create(t, 'none', { [limitProperty]: '1' });
    table = await table.append([{ id: 1n }]);
    const first = table.metadata['current-snapshot-id'];
    table = await table.append([{ id: 2n }]);
    assert.deepEqual(await versions(table.directory), [
      'v1.metadata.json',
      'v2.metadata.json',
      'v3.metadata.json',
    ]);
    table = await table.updateProperties({
      [cleanupProperty]: 'TRUE',
      [codecProperty]: 'gzip',
    });
    assert.deepEqual(await versions(table.directory), [
      'v1.metadata.json',
      'v3.metadata.json',
      'v4.metadata.json',
    ]);
    table = await table.append([{ id: 3n }]);
    assert.deepEqual(await versions(table.directory), [
      'v1.metadata.json',
      'v4.metadata.json',
      'v5.gz.metadata.json',
    ]);
    assert.deepEqual(await Array.fromAsync(table.scan({ snapshotId: first })), [
      { id: 1n },
    ]);
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
      [1n, 2n, 3n],
    );
  },
);

test(
  'applies a new retention limit immediately and keeps metadata deletion inside the table directory',
  async (t) => {
    let table = await create(t, 'none', {
      [limitProperty]: '5',
      [cleanupProperty]: 'true',
    });
    for (let id = 1n; id <= 3n; id++) {
      table = await table.append([{ id }]);
    }
    const outside = await create(t, 'none');
    const old = structuredClone(table.metadata);
    old['metadata-log'].unshift({
      'timestamp-ms': 0,
      'metadata-file': outside.metadataLocation,
    });
    await fs.writeFile(
      fileURLToPath(table.metadataLocation),
      stringifyIcebergJson(old),
    );
    table = await table.refresh();
    table = await table.updateProperties({ [limitProperty]: '0' });
    assert.deepEqual(await versions(table.directory), [
      'v4.metadata.json',
      'v5.metadata.json',
    ]);
    assert.deepEqual(
      table.metadata['metadata-log'].map((entry) =>
        basename(entry['metadata-file']),
      ),
      ['v4.metadata.json'],
    );
    assert.deepEqual(await versions(outside.directory), ['v1.metadata.json']);
    assert.equal(
      await fs.readFile(
        join(table.directory, 'metadata', 'version-hint.text'),
        'utf8',
      ),
      '5',
    );
  },
);

test(
  'finishes tracked metadata cleanup after a process exits following publication',
  async (t) => {
    let table = await create(t, 'gzip', {
      [limitProperty]: '1',
      [cleanupProperty]: 'true',
    });
    table = await table.append([{ id: 1n }]);
    await assert.rejects(
      execute(
        process.execPath,
        evalArgs(
          `
    import fs from 'node:fs/promises';
    import { basename } from 'node:path';
    const unlink = fs.unlink;
    fs.unlink = path => {
      if (basename(path) === 'v1.gz.metadata.json') process.exit(38);
      return unlink(path);
    };
    const [entry, directory] = process.argv.slice(-2);
    const { LocalTable } = await import(entry);
    const table = await LocalTable.open(directory);
    await table.append([{ id: 2n }]);
  `,
          library,
          table.directory,
        ),
      ),
      (error) => error.code === 38,
    );
    assert.deepEqual(await versions(table.directory), [
      'v1.gz.metadata.json',
      'v2.gz.metadata.json',
      'v3.gz.metadata.json',
    ]);
    const reopened = await LocalTable.open(table.directory);
    assert.deepEqual(
      (await Array.fromAsync(reopened.scan())).map((row) => row.id).sort(),
      [1n, 2n],
    );
    assert.deepEqual(await versions(table.directory), [
      'v2.gz.metadata.json',
      'v3.gz.metadata.json',
    ]);
    assert.ok(
      (await fs.readdir(join(table.directory, 'metadata'))).every(
        (name) => !name.startsWith('.'),
      ),
    );
  },
);

test('reports local metadata sizes and expiration work', async t => {
  let table = await create(t, 'gzip', { [cleanupProperty]: 'true', [limitProperty]: '1' });
  table = await table.append([{ id: 1n }]);
  table = await table.append([{ id: 2n }]);
  const stats = await table.metadataFileStats();
  assert.deepEqual(stats.versions, [2, 3]);
  assert.equal(stats.fileCount, 2);
  assert.ok(stats.bytes > 0);
  const result = await table.expireSnapshotsWithStats({ olderThan: Date.now() + 1000, retainLast: 1, cleanupLevel: 'all' });
  assert.equal(result.expiredSnapshots, 1);
  assert.ok(result.deletedFiles > 0);
  assert.equal((await Array.fromAsync(result.table.scan())).length, 2);
});
