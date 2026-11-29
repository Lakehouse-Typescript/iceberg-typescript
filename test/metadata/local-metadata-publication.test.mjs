import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { test } from 'node:test';
import {
  CommitConflictError,
  LocalCommitUnknownError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { writeStaged } from '../../dist/table/local/metadata.js';
import { evalArgs, mockMethod } from '../runtime/helpers.mjs';
import {
  cleanupProperty,
  codecProperty,
  create,
  execute,
  library,
  limitProperty,
  schema,
  versions,
} from './local-metadata-fixture.mjs';

function interceptLinks(t, intercept) {
  const link = fs.link;
  mockMethod(t, fs, 'link', (source, destination) =>
    intercept(link, source, destination),
  );
}

test('confirms published bytes when a metadata link changes identity', async (
  t,
) => {
  const publications = new Set();
  interceptLinks(t, (link, source, destination) =>
    publications.has(destination)
      ? fs.copyFile(source, destination, fs.constants.COPYFILE_EXCL)
      : link(source, destination),
  );
  for (const [codec, durability] of [['none', 'sync'], ['gzip', 'buffered']]) {
    const table = await create(t, codec, {}, durability);
    const metadata = join(table.directory, 'metadata');
    const suffix = codec === 'gzip' ? '.gz.metadata.json' : '.metadata.json';
    publications.add(join(metadata, 'v2' + suffix));
    if (durability === 'sync') {
      publications.add(join(metadata, '.v2.metadata.commit'));
    }
    const committed = await table.append([{ id: 1n }], { retries: 0 });
    const next = await committed.append([{ id: 2n }], { retries: 0 });
    const reopened = await LocalTable.open(table.directory);
    assert.equal(reopened.metadataLocation, next.metadataLocation);
    const rows = await Array.fromAsync(reopened.scan());
    assert.deepEqual(rows.map(({ id }) => id).sort(), [1n, 2n]);
  }
});

test('confirms a metadata claim after a lost link acknowledgement', async (t) => {
  let confirm;
  let acknowledged;
  interceptLinks(t, async (link, source, destination) => {
    await link(source, destination);
    if (!acknowledged && basename(destination) === '.v2.metadata.commit') {
      acknowledged = true;
      await confirm?.();
      throw Object.assign(new Error('Lost link acknowledgement'), {
        code: 'EEXIST',
      });
    }
  });
  for (const durability of ['sync', 'buffered']) {
    const table = await create(t, 'gzip', {}, durability);
    acknowledged = false;
    confirm = durability === 'sync'
      ? () => LocalTable.open(table.directory)
      : undefined;
    const committed = await table.append([{ id: 1n }], { retries: 0 });
    assert.equal(committed.metadataVersion, 2);
    assert.deepEqual(await Array.fromAsync(committed.scan()), [{ id: 1n }]);
    assert.ok(acknowledged);
  }
});

test('cleans staged files after a definitive metadata link failure', async (t) => {
  const table = await create(t, 'none');
  interceptLinks(t, (link, source, destination) => {
    if (basename(destination) === '.v2.metadata.commit') {
      throw Object.assign(new Error('Hard links are unsupported'), {
        code: 'EOPNOTSUPP',
      });
    }
    return link(source, destination);
  });
  await assert.rejects(table.append([{ id: 1n }], { retries: 0 }), {
    code: 'EOPNOTSUPP',
  });
  assert.deepEqual(await fs.readdir(join(table.directory, 'data')), []);
  assert.deepEqual(
    (await fs.readdir(join(table.directory, 'metadata'))).sort(),
    ['v1.metadata.json', 'version-hint.text'],
  );
});

test(
  'a directory sync failure after local publication leaves the committed files intact',
  { skip: process.platform === 'win32' },
  async (t) => {
    const table = await create(t, 'none');
    const metadataDirectory = join(table.directory, 'metadata');
    let published = false;
    let fail = true;
    interceptLinks(t, async (link, source, destination) => {
      await link(source, destination);
      if (destination === join(metadataDirectory, 'v2.metadata.json')) {
        published = true;
      }
    });
    const open = fs.open;
    mockMethod(t, fs, 'open', async (path, ...args) => {
      const handle = await open(path, ...args);
      if (published && fail && path === metadataDirectory) {
        handle.sync = async () => {
          fail = false;
          throw new Error('directory sync failed');
        };
      }
      return handle;
    });
    await assert.rejects(
      table.append([{ id: 1n }]),
      (error) =>
        error instanceof LocalCommitUnknownError &&
        error.cause?.message === 'directory sync failed',
    );
    assert.equal(fail, false);
    assert.deepEqual(
      await Array.fromAsync((await LocalTable.open(table.directory)).scan()),
      [{ id: 1n }],
    );
  },
);

test('buffered file staging leaves an existing file intact', async (t) => {
  const directory = await fs.mkdtemp(join(tmpdir(), 'iceberg-staged-'));
  t.after(() => fs.rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'data');
  await writeStaged(path, Buffer.from('original'), undefined, false);
  await assert.rejects(
    writeStaged(path, Buffer.from('replacement'), undefined, false),
    { code: 'EEXIST' },
  );
  assert.equal(await fs.readFile(path, 'utf8'), 'original');
});

test(
  'buffered and synced creators publish exactly one complete metadata version',
  async (t) => {
    const directory = await fs.mkdtemp(join(tmpdir(), 'iceberg-buffered-'));
    t.after(() => fs.rm(directory, { recursive: true, force: true }));
    for (let attempt = 0; attempt < 5; attempt++) {
      const path = join(directory, String(attempt));
      await fs.mkdir(path);
      const settled = await Promise.allSettled([
        LocalTable.create(path, schema, {
          durability: 'buffered',
          properties: { [codecProperty]: 'gzip' },
        }),
        LocalTable.create(path, schema),
      ]);
      const accepted = settled.filter((item) => item.status === 'fulfilled');
      assert.equal(accepted.length, 1);
      assert.equal((await versions(path)).length, 1);
      assert.equal(
        await fs.readFile(join(path, 'metadata', 'version-hint.text'), 'utf8'),
        '1',
      );
      assert.deepEqual(await fs.readdir(path), ['metadata']);
      const published = await accepted[0].value.append([{ id: 1n }]);
      const reopened = await LocalTable.open(path, { durability: 'buffered' });
      assert.equal(reopened.metadataLocation, published.metadataLocation);
      const refreshed = await reopened.refresh();
      const transaction = await refreshed.transaction(async (tx) =>
        tx.table.append([{ id: 2n }]),
      );
      assert.deepEqual(
        (await Array.fromAsync(transaction.scan())).map((row) => row.id).sort(),
        [1n, 2n],
      );
    }
  },
);

test(
  'a delayed writer cannot publish a second filename for the same metadata version',
  { timeout: 15_000 },
  async (t) => {
    const table = await create(t, 'none');
    const directory = join(table.directory, 'metadata');
    const claim = join(directory, '.v2.metadata.commit');
    const waiting = Promise.withResolvers();
    const resume = Promise.withResolvers();
    let paused = false;
    interceptLinks(t, async (link, source, destination) => {
      if (destination === claim && !paused) {
        paused = true;
        waiting.resolve();
        await resume.promise;
      }
      return link(source, destination);
    });

    const stale = assert.rejects(
      table.append([{ id: 1n }], { retries: 0 }),
      CommitConflictError,
    );
    try {
      await Promise.race([waiting.promise, stale]);
      assert.equal(paused, true);
      const winner = await table.updateProperties({ [codecProperty]: 'gzip' });
      assert.equal(basename(winner.metadataLocation), 'v2.metadata.json');
      assert.equal(winner.metadata.properties[codecProperty], 'gzip');
    } finally {
      resume.resolve();
      await stale;
    }
    const files = await fs.readdir(directory);
    assert.deepEqual(
      files.filter((name) => name.startsWith('v2.')),
      ['v2.metadata.json'],
    );
    assert.ok(files.every((name) => !name.startsWith('.')));
    assert.deepEqual(await fs.readdir(join(table.directory, 'data')), []);
    assert.equal((await LocalTable.open(table.directory)).metadataVersion, 2);
  },
);

for (const durability of ['sync', 'buffered']) {
  test(`recovers a ${durability
    } gzip metadata commit after a writer exits during publication`, async (
    t) => {
    const table = await create(t, 'gzip', {}, durability);
    await assert.rejects(
      execute(
        process.execPath,
        evalArgs(
          `
      import fs from 'node:fs/promises';
      import { basename } from 'node:path';
      const link = fs.link;
      fs.link = (source, destination) => {
        if (basename(destination) === 'v2.gz.metadata.json') process.exit(37);
        return link(source, destination);
      };
      const [entry, directory, durability] = process.argv.slice(-3);
      const { LocalTable } = await import(entry);
      const table = await LocalTable.open(directory, { durability });
      await table.append([{ id: 1n }]);
    `,
          library,
          table.directory,
          durability,
        ),
      ),
      (error) => error.code === 37,
    );
    const directory = join(table.directory, 'metadata');
    const interrupted = await fs.readdir(directory);
    assert.ok(interrupted.includes('.v2.metadata.commit'));
    assert.ok(!interrupted.includes('v2.gz.metadata.json'));
    const openers = await Promise.all(
      Array.from({ length: 4 }, () => LocalTable.open(table.directory)),
    );
    for (const reopened of openers) {
      assert.equal(basename(reopened.metadataLocation), 'v2.gz.metadata.json');
      assert.deepEqual(await Array.fromAsync(reopened.scan()), [{ id: 1n }]);
    }
    assert.ok(
      (await fs.readdir(directory)).every((name) => !name.startsWith('.')),
    );
    assert.equal(
      await fs.readFile(join(directory, 'version-hint.text'), 'utf8'),
      '2',
    );
  });
}

test(
  'retains the files of a claimed append or transaction when publication cannot be confirmed',
  async (t) => {
    let fail = true;
    interceptLinks(t, (link, source, destination) => {
      if (fail && basename(destination) === 'v2.gz.metadata.json') {
        throw Object.assign(
          new Error('Injected metadata publication failure'),
          {
            code: 'EIO',
          },
        );
      }
      return link(source, destination);
    });
    for (const transactional of [false, true]) {
      fail = true;
      const table = await create(t, 'gzip');
      const write = transactional
        ? table.transaction(async (tx) => {
            await tx.table.append([{ id: 1n }]);
          })
        : table.append([{ id: 1n }]);
      await assert.rejects(
        write,
        (error) =>
          error instanceof LocalCommitUnknownError &&
          basename(error.metadataLocation) === 'v2.gz.metadata.json',
      );
      fail = false;
      const reopened = await table.refresh();
      assert.deepEqual(await Array.fromAsync(reopened.scan()), [{ id: 1n }]);
      assert.equal((await fs.readdir(join(table.directory, 'data'))).length, 1);
    }
  },
);

test(
  'a failed snapshot file write waits for sibling writes before cleaning up',
  { timeout: 15_000 },
  async (t) => {
    const table = await create(t, 'none');
    const manifestStarted = Promise.withResolvers();
    const resumeManifest = Promise.withResolvers();
    const listFailed = Promise.withResolvers();
    const write = localFileIO.write;
    mockMethod(t, localFileIO, 'write', async (path, bytes) => {
      if (path.endsWith('-m0.avro')) {
        manifestStarted.resolve();
        await resumeManifest.promise;
      } else if (basename(path).startsWith('snap-')) {
        listFailed.resolve();
        throw new Error('Injected manifest list write failure');
      }
      return write(path, bytes);
    });

    const failed = assert.rejects(
      table.append([{ id: 1n }]),
      /Injected manifest list write failure/,
    );
    try {
      await Promise.race([
        Promise.all([manifestStarted.promise, listFailed.promise]),
        failed.then(() =>
          assert.fail(
            'Append finished while a snapshot file was still being written',
          ),
        ),
      ]);
      const reopened = await LocalTable.open(table.directory);
      assert.equal(reopened.metadataVersion, 1);
      assert.deepEqual(await Array.fromAsync(reopened.scan()), []);
    } finally {
      resumeManifest.resolve();
      await failed;
    }
    assert.deepEqual(
      (await fs.readdir(join(table.directory, 'metadata'))).sort(),
      ['v1.metadata.json', 'version-hint.text'],
    );
    assert.deepEqual(await fs.readdir(join(table.directory, 'data')), []);
  },
);

test(
  'a publisher rechecks the current version after reading a reused claim',
  { timeout: 15_000 },
  async (t) => {
    const table = await create(t, 'none');
    const claim = join(table.directory, 'metadata', '.v2.metadata.commit');
    const staleWaiting = Promise.withResolvers();
    const staleReady = Promise.withResolvers();
    const staleClaimed = Promise.withResolvers();
    const staleResume = Promise.withResolvers();
    const winnerWaiting = Promise.withResolvers();
    const winnerResume = Promise.withResolvers();
    let staleSource;
    let paused = false;
    interceptLinks(t, async (link, source, destination) => {
      if (
        source === claim &&
        destination.endsWith('.metadata.publish') &&
        !paused
      ) {
        paused = true;
        winnerWaiting.resolve();
        await winnerResume.promise;
      }
      if (destination !== claim) {
        return link(source, destination);
      }
      if (staleSource === undefined) {
        staleSource = source;
        staleWaiting.resolve();
        await staleReady.promise;
        await link(source, destination);
        staleClaimed.resolve();
        await staleResume.promise;
        return;
      }
      return link(source, destination);
    });

    const stale = assert.rejects(
      table.append([{ id: 1n }], { retries: 0 }),
      CommitConflictError,
    );
    let winner;
    try {
      await Promise.race([staleWaiting.promise, stale]);
      winner = table.updateProperties({ [codecProperty]: 'gzip' });
      await Promise.race([winnerWaiting.promise, winner]);
      assert.equal(paused, true);
      assert.equal(
        basename((await LocalTable.open(table.directory)).metadataLocation),
        'v2.metadata.json',
      );
      staleReady.resolve();
      await Promise.race([staleClaimed.promise, stale]);
      winnerResume.resolve();
      assert.equal(
        basename((await winner).metadataLocation),
        'v2.metadata.json',
      );
    } finally {
      winnerResume.resolve();
      staleReady.resolve();
      staleResume.resolve();
      await Promise.all([stale, winner]);
    }
    assert.deepEqual(await versions(table.directory), [
      'v1.metadata.json',
      'v2.metadata.json',
    ]);
  },
);

test(
  'a delayed publication cannot recreate pruned metadata or delete committed data',
  { timeout: 15_000 },
  async (t) => {
    const table = await create(t, 'none', {
      [limitProperty]: '1',
      [cleanupProperty]: 'true',
    });
    const waiting = Promise.withResolvers();
    const resume = Promise.withResolvers();
    let paused = false;
    interceptLinks(t, async (link, source, destination) => {
      if (basename(destination) === 'v2.metadata.json' && !paused) {
        paused = true;
        waiting.resolve();
        await resume.promise;
      }
      return link(source, destination);
    });
    const delayed = assert.rejects(
      table.append([{ id: 1n }], { retries: 0 }),
      LocalCommitUnknownError,
    );
    try {
      await Promise.race([waiting.promise, delayed]);
      assert.equal(paused, true);
      let current = await LocalTable.open(table.directory);
      current = await current.append([{ id: 2n }]);
      await current.append([{ id: 3n }]);
    } finally {
      resume.resolve();
      await delayed;
    }
    const current = await table.refresh();
    assert.deepEqual(await versions(table.directory), [
      'v3.metadata.json',
      'v4.metadata.json',
    ]);
    assert.deepEqual(
      (await Array.fromAsync(current.scan())).map((row) => row.id).sort(),
      [1n, 2n, 3n],
    );
    assert.ok(
      (await fs.readdir(join(table.directory, 'metadata'))).every(
        (name) => !name.startsWith('.'),
      ),
    );
  },
);
