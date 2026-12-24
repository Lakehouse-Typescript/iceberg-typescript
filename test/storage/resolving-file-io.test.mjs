import assert from 'node:assert/strict';
import {
  access,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, parse } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import {
  createResolvingFileIO,
  localFileIO,
} from '../../dist/entrypoints/storage.js';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { checkedRangeReader } from '../../dist/io/files/file-io.js';
import { localFileLocation } from '../../dist/metadata/location.js';

async function temporaryDirectory(t) {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-resolving-io-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

function inMemoryIO() {
  return {
    objects: new Map(),
    ranges: [],
    deleted: [],
    async read(path, signal) {
      signal?.throwIfAborted();
      if (!this.objects.has(path)) {
        throw new Error(`Missing object ${path}`);
      }
      return this.objects.get(path);
    },
    async size(path, signal) {
      return BigInt((await this.read(path, signal)).length);
    },
    readRange: checkedRangeReader(
      async function (path, offset, length, size, signal) {
        const bytes = await this.read(path, signal);
        this.ranges.push({ path, offset, length, size, signal });
        if (size !== undefined && size !== BigInt(bytes.length)) {
          throw new Error('Unexpected size');
        }
        return bytes.subarray(Number(offset), Number(offset) + length);
      },
    ),
    async *listFiles(directory, signal) {
      for (const path of this.objects.keys()) {
        signal?.throwIfAborted();
        if (path.startsWith(directory)) {
          yield { path, lastModifiedMs: 0, version: 'mem-v1' };
        }
      }
    },
    async write(path, bytes, signal) {
      signal?.throwIfAborted();
      if (this.objects.has(path)) {
        throw new Error('Already exists');
      }
      this.objects.set(path, Buffer.from(bytes));
    },
    async delete(path) {
      this.deleted.push(path);
      this.objects.delete(path);
    },
    async deleteFileIfUnchanged(file, signal) {
      signal?.throwIfAborted();
      return file.version === 'mem-v1' && this.objects.delete(file.path);
    },
  };
}

test(
  'routes unchanged locations, capabilities, cancellation, and a mixed-storage table scan',
  async (t) => {
    const dir = await temporaryDirectory(t);
    const memory = inMemoryIO();
    const adapters = { file: localFileIO, Mem: memory };
    const routed = createResolvingFileIO(adapters);
    delete adapters.Mem;
    const signal = new AbortController().signal;
    const remote = 'MEM://bucket/key%2F';
    await routed.write(remote, Buffer.from('abcdef'), signal);
    assert.equal((await routed.read(remote, signal)).toString(), 'abcdef');
    assert.equal(await routed.size(remote, signal), 6n);
    assert.equal(
      (await routed.readRange(remote, 2n, 3, 6n, signal)).toString(),
      'cde',
    );
    assert.deepEqual(memory.ranges, [
      { path: remote, offset: 2n, length: 3, size: 6n, signal },
    ]);
    const [listed] = await Array.fromAsync(
      routed.listFiles('MEM://bucket', signal),
    );
    assert.equal(listed.path, remote);
    assert.equal(
      await routed.deleteFileIfUnchanged({ ...listed, version: 'old' }),
      false,
    );
    assert.equal(await routed.createWriter(remote, signal), undefined);
    await assert.rejects(
      routed.write(remote, Buffer.from('different')),
      /Already exists/,
    );
    assert.equal(await routed.deleteFileIfUnchanged(listed), true);
    await assert.rejects(
      routed.read('unsupported://bucket/key'),
      /No File I\/O adapter/,
    );
    await assert.rejects(routed.read('relative/path'), /absolute local path/);
    assert.throws(
      () => createResolvingFileIO({ mem: memory, MEM: memory }),
      /duplicate/,
    );
    await assert.rejects(
      routed.read('mem://bucket/no-file', AbortSignal.abort(new Error('stop'))),
      /stop/,
    );

    const local = join(dir, 'a b');
    const stage = await routed.createWriter(local);
    await stage.append(Buffer.from('local'));
    await stage.finish();
    assert.equal(
      (await routed.read(localFileLocation(local))).toString(),
      'local',
    );
    await routed.delete(local);
    await assert.rejects(access(local), { code: 'ENOENT' });

    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    let table = await LocalTable.create(join(dir, 'table'), schema);
    table = await table.append([{ id: 1 }, { id: 2 }]);
    const [task] = await table.planFiles();
    const path = 'mem://bucket/data.parquet';
    await routed.write(path, await routed.read(task.file.path));
    const mixed = await IcebergTable.fromMetadata(
      table.metadataLocation,
      routed,
    );
    const result = await Array.fromAsync(
      mixed.scan({}, [{ ...task, file: { ...task.file, path } }]),
    );
    assert.deepEqual(result, [{ id: 1 }, { id: 2 }]);
    assert.ok(
      memory.ranges.some(
        (read) => read.path === path && read.size === task.file.fileSize,
      ),
    );
  },
);

test(
  'advertises only common read capabilities for mixed read-only adapters',
  async () => {
    const source = {
      async read() {
        return Buffer.from('data');
      },
    };
    const router = createResolvingFileIO({ mem: source, file: localFileIO });
    assert.equal((await router.read('mem://bucket/data')).toString(), 'data');
    assert.equal(router.write, undefined);
    assert.equal(router.readRange, undefined);
    assert.equal(router.size, undefined);
    assert.equal(router.listFiles, undefined);
  },
);

test(
  'preserves URI delimiter characters in native local paths',
  { skip: process.platform === 'win32' },
  async (t) => {
    const dir = await temporaryDirectory(t);
    const io = createResolvingFileIO({ file: localFileIO });
    const path = join(dir, '100% complete?#metadata.json');
    const contents = Buffer.from('native path');

    await io.write(path, contents);
    assert.deepEqual(await io.read(path), contents);
    assert.equal(await io.size(path), BigInt(contents.length));
    await io.delete(path);
    await assert.rejects(access(path), { code: 'ENOENT' });
  },
);

test(
  'groups bulk deletes by shared adapter, falls back per file, and forwards native prefix deletes',
  async () => {
    const native = inMemoryIO();
    const fallback = inMemoryIO();
    const calls = [];
    native.deleteFiles = async function (paths, signal) {
      calls.push({ paths, signal });
      for await (const path of paths) {
        await this.delete(path);
      }
    };
    native.deletePrefix = async function (prefix, signal) {
      calls.push({ prefix, signal });
      for await (const file of this.listFiles(prefix, signal)) {
        await this.delete(file.path);
      }
    };
    const io = createResolvingFileIO({
      mem: native,
      alias: native,
      other: fallback,
    });
    const signal = new AbortController().signal;
    const paths = [
      'mem://bucket/one',
      'other://bucket/two',
      'alias://bucket/three',
    ];
    async function* source() {
      for (const path of paths) {
        await io.write(path, Buffer.of(1));
        yield path;
      }
    }
    await io.deleteFiles(source(), signal);
    assert.deepEqual(calls, [{ paths: [paths[0], paths[2]], signal }]);
    assert.deepEqual(fallback.deleted, [paths[1]]);
    assert.equal(native.objects.size, 0);
    assert.equal(fallback.objects.size, 0);
    await io.write('alias://bucket/set/four', Buffer.of(1));
    await io.deletePrefix('alias://bucket/set/', signal);
    assert.deepEqual(calls.at(-1), { prefix: 'alias://bucket/set/', signal });
    assert.equal(native.objects.size, 0);
    await assert.rejects(
      io.deletePrefix('other://bucket/'),
      /does not support prefix/,
    );
  },
);

test(
  'local bulk and prefix deletes handle missing files, hidden entries, and symlinks as leaves',
  async (t) => {
    const dir = await temporaryDirectory(t);
    const outside = join(dir, 'outside');
    await mkdir(outside);
    const survived = join(outside, 'survived.txt');
    await writeFile(survived, 'untouched');
    const prefix = join(dir, 'exact');
    await mkdir(join(prefix, '.hidden'), { recursive: true });
    await writeFile(join(prefix, '.hidden', 'hidden-file'), 'hidden');
    await symlink(outside, join(prefix, 'inside-link'), 'dir');
    const beside = join(dir, 'exact-sibling');
    await writeFile(beside, 'sibling');
    const link = join(dir, 'top-link');
    await symlink(outside, link, 'dir');
    await localFileIO.deletePrefix(link + '/');
    await assert.rejects(access(link), { code: 'ENOENT' });
    await assert.rejects(
      localFileIO.deletePrefix(
        pathToFileURL(prefix).href,
        AbortSignal.abort(new Error('cancel prefix')),
      ),
      /cancel prefix/,
    );
    await access(prefix);
    await localFileIO.deletePrefix(pathToFileURL(prefix).href);
    await localFileIO.deletePrefix(prefix);
    await assert.rejects(access(prefix), { code: 'ENOENT' });
    assert.equal(await readFile(survived, 'utf8'), 'untouched');
    assert.equal(await readFile(beside, 'utf8'), 'sibling');
    await assert.rejects(
      localFileIO.deletePrefix(parse(dir).root),
      /filesystem root/,
    );
    await assert.rejects(
      localFileIO.deletePrefix('relative'),
      /must be absolute/,
    );

    const one = join(dir, 'one');
    const two = join(dir, 'two');
    await writeFile(one, 'one');
    await writeFile(two, 'two');
    await assert.rejects(
      localFileIO.deleteFiles([one, pathToFileURL(two).href, one, outside]),
      AggregateError,
    );
    await assert.rejects(access(one), { code: 'ENOENT' });
    await assert.rejects(access(two), { code: 'ENOENT' });
    assert.equal(await readFile(survived, 'utf8'), 'untouched');
  },
);
