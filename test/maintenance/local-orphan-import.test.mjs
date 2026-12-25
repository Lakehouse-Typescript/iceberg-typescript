import assert from 'node:assert/strict';
import fs, { readdir, rename, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { create, execute, library, schema }
  from '../metadata/local-metadata-fixture.mjs';
import { evalArgs, mockMethod } from '../runtime/helpers.mjs';

const skip = Boolean(process.versions.deno);
const old = new Date('2020-01-01');

async function fixture(t, durability = 'sync') {
  const initial = await create(t, 'none', {}, durability);
  const table = await initial.append([{ id: 1n }]);
  const path = join(table.directory, 'historical.parquet');
  const bytes = encodeParquet(schema, [{ id: 2n }]);
  await writeFile(path, bytes);
  await utimes(path, old, old);
  const file = await table.describeDataFile(path);
  return { table, path, file, bytes };
}

async function verify(table, ids) {
  const reopened = await LocalTable.open(table.directory);
  const rows = await Array.fromAsync(reopened.scan());
  assert.deepEqual(rows.map(({ id }) => id).sort(), ids);
  assert.equal(await reopened.countRows(), BigInt(ids.length));
}

test('cleanup and a separate importer preserve every acknowledged row',
  { skip }, async (t) => {
    const { table, path } = await fixture(t);
    const first = join(table.directory, 'first.parquet');
    await writeFile(first, 'orphan');
    await utimes(first, old, old);
    const inventory = await Array.fromAsync(
      localFileIO.listFiles(table.directory),
    );
    const files = [first, path].map((name) =>
      inventory.find((item) => item.path === pathToFileURL(name).href),
    );
    let checked = false;
    const remove = localFileIO.deleteFileIfUnchanged;
    const intercept = async (file, signal) => {
      const deleted = await remove(file, signal);
      if (file.path !== files[0].path) {
        return deleted;
      }
      assert.equal(deleted, true);
      await execute(process.execPath, evalArgs(`
        import assert from 'node:assert/strict';
        const [entry, directory, path] = process.argv.slice(-3);
        const { LocalTable } = await import(entry);
        const table = await LocalTable.open(directory);
        const file = await table.describeDataFile(path);
        await assert.rejects(table.appendFiles([file], { retries: 0 }),
          { icebergCode: 'COMMIT_CONFLICT' });
      `, library, table.directory, path));
      checked = true;
      return deleted;
    };
    mockMethod(t, localFileIO, 'deleteFileIfUnchanged', intercept);
    const cleanup = await table.removeOrphanFiles({
      dryRun: false, inventory: files,
    });
    assert.ok(checked);
    assert.deepEqual(cleanup.deleted, files.map((file) => file.path));
    await verify(table, [1n]);
  });

for (const durability of ['sync', 'buffered']) {
  test(`a ${durability} import rejects a file removed at commit`,
    { skip }, async (t) => {
      const { table, file } = await fixture(t, durability);
      await assert.rejects(table.appendFiles([file], {
        async onProgress({ phase }) {
          if (phase === 'commit') {
            const cleanup = await table.removeOrphanFiles({ dryRun: false });
            assert.deepEqual(cleanup.deleted, [file.path]);
          }
        },
      }), { icebergCode: 'FILE_PRECONDITION_FAILED' });
      await verify(table, [1n]);
    });
}

test('transaction publication rejects a same-size import replacement',
  { skip }, async (t) => {
    const { table, path, file, bytes } = await fixture(t);
    await assert.rejects(table.transaction(async (tx) => {
      await tx.table.appendFiles([file]);
      await tx.table.updateProperties({ staged: 'true' });
      await writeFile(path + '.new', bytes);
      await utimes(path + '.new', old, old);
      await rename(path + '.new', path);
    }), { icebergCode: 'FILE_PRECONDITION_FAILED' });
    assert.equal((await table.refresh()).metadataLocation,
      table.metadataLocation);
    await verify(table, [1n]);
  });

test('an import protects the window between validation and its metadata claim',
  { skip }, async (t) => {
    const { table, file } = await fixture(t);
    const link = fs.link;
    let checked = false;
    mockMethod(t, fs, 'link', async (from, to) => {
      if (to.endsWith('.metadata.commit')) {
        await assert.rejects(table.removeOrphanFiles({ dryRun: false }),
          { icebergCode: 'COMMIT_CONFLICT' });
        checked = true;
      }
      return link(from, to);
    });
    await table.appendFiles([file]);
    assert.ok(checked);
    const cleanup = await table.removeOrphanFiles({ dryRun: false });
    assert.deepEqual(cleanup.candidates, []);
    await verify(table, [1n, 2n]);
  });

for (const claimed of [false, true]) {
  const timing = claimed ? 'after' : 'before';
  test(`reclaims crashed import files ${timing} the metadata claim`,
    { skip }, async (t) => {
      const { table, path } = await fixture(t);
      const metadata = join(table.directory, 'metadata');
      const hidden = async () => (await readdir(metadata))
        .filter((name) => name.startsWith('.'));
      const keep = '.other.metadata.tmp';
      await writeFile(join(metadata, keep), 'unrelated');
      await assert.rejects(execute(process.execPath, evalArgs(`
        import fs from 'node:fs/promises';
        const [entry, directory, path] = process.argv.slice(-3);
        const { LocalTable } = await import(entry);
        const table = await LocalTable.open(directory);
        const link = fs.link;
        fs.link = async (from, to) => {
          if (to.endsWith('.metadata.commit')) {
            if (${claimed}) await link(from, to);
            process.exit(37);
          }
          return link(from, to);
        };
        await table.appendFiles([await table.describeDataFile(path)]);
      `, library, table.directory, path)), { code: 37 });
      const interrupted = await hidden();
      assert.ok(interrupted.some((name) => name.endsWith('.import')));
      assert.ok(interrupted.some((name) =>
        name !== keep && name.endsWith('.metadata.tmp')));
      await verify(table, claimed ? [1n, 2n] : [1n]);
      assert.deepEqual(await hidden(), [keep]);
      const cleanup = await table.removeOrphanFiles({ dryRun: false });
      assert.equal(cleanup.deleted.length, claimed ? 0 : 1);
    });
}

test('an active importer survives a concurrent reopen and dry run',
  { skip }, async (t) => {
    const { table, file } = await fixture(t);
    const metadata = join(table.directory, 'metadata');
    let checked = false;
    await table.appendFiles([file], {
      async onProgress({ phase }) {
        if (phase === 'commit') {
          const before = await readdir(metadata);
          assert.ok(before.some((name) => name.endsWith('.metadata.tmp')));
          await execute(process.execPath, evalArgs(`
            import assert from 'node:assert/strict';
            const [entry, directory, path] = process.argv.slice(-3);
            const { LocalTable } = await import(entry);
            const other = await LocalTable.open(directory);
            const preview = await other.removeOrphanFiles();
            assert.deepEqual(preview.candidates, [path]);
          `, library, table.directory, file.path));
          assert.deepEqual((await readdir(metadata)).sort(), before.sort());
          checked = true;
        }
      },
    });
    assert.ok(checked);
    await verify(table, [1n, 2n]);
  });

test('cleanup rejects a stale listing when an import publishes first',
  { skip }, async (t) => {
    const { table, file } = await fixture(t);
    const inventory = await Array.fromAsync(
      localFileIO.listFiles(table.directory),
    );
    await assert.rejects(table.removeOrphanFiles({
      dryRun: false,
      inventory: (async function* () {
        yield* inventory;
        await table.appendFiles([file]);
      })(),
    }), { icebergCode: 'COMMIT_CONFLICT' });
    await verify(table, [1n, 2n]);
  });
