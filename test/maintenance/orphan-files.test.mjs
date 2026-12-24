import assert from 'node:assert/strict';
import { once } from 'node:events';
import {
  access,
  mkdtemp,
  mkdir,
  readFile,
  rename,
  rm,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import {
  createMetadata,
  RestCatalog,
  stringifyIcebergJson,
} from '../../dist/index.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';
import { localFileLocation } from '../../dist/metadata/location.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const deno = Boolean(process.versions.deno);
const conditionalDelete = { icebergCode: 'UNSUPPORTED_FEATURE' };
const old = new Date('2020-01-01T00:00:00Z');
const uri = (path) => pathToFileURL(path).href;
const json = (body) => new Response(stringifyIcebergJson(body));
async function oldFile(path) {
  await writeFile(path, 'left behind');
  await utimes(path, old, old);
  return uri(path);
}

test(
  'orphan cleanup previews and removes aged local files while preserving history and links',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orphan-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const root = join(dir, 'table');
    const original = await LocalTable.create(root, schema, {
      formatVersion: 3,
    });
    const first = await original.append([{ id: 1n }], { format: 'parquet' });
    const tagged = await first.setRef(
      'saved',
      first.metadata['current-snapshot-id'],
      'tag',
    );
    const latest = await tagged.append([{ id: 2n }], { format: 'parquet' });
    const protectedFiles = [
      original.metadataLocation,
      first.metadataLocation,
      latest.metadataLocation,
      ...latest.metadata.snapshots.map((snapshot) => snapshot['manifest-list']),
      ...(await Array.fromAsync(latest.scanMetadata('all_files'))).map(
        (file) => file.file_path,
      ),
      uri(join(root, 'metadata', 'version-hint.text')),
    ];
    await Promise.all(
      protectedFiles.map((path) => utimes(fileURLToPath(path), old, old)),
    );
    const orphans = [
      await oldFile(join(root, 'data', 'old%2Fname.parquet')),
      await oldFile(join(root, 'metadata', 'uncommitted.metadata.json')),
    ].sort();
    const listedOrphans = orphans.map((path) =>
      localFileLocation(fileURLToPath(path))).sort();
    const outside = await oldFile(join(dir, 'outside.parquet'));
    await symlink(fileURLToPath(outside), join(root, 'data', 'link.parquet'));
    await writeFile(join(root, 'data', 'recent.parquet'), '');
    await oldFile(join(root, 'metadata', '.v99.metadata.publish'));
    const preview = await original.removeOrphanFiles();
    assert.deepEqual([...preview.candidates].sort(), listedOrphans);
    assert.equal(preview.metadataLocation, latest.metadataLocation);
    assert.deepEqual(preview.deleted, []);
    await Promise.all(orphans.map((path) => access(fileURLToPath(path))));
    if (deno) {
      await assert.rejects(
        latest.removeOrphanFiles({ dryRun: false }), conditionalDelete,
      );
      await Promise.all(orphans.map((path) => access(fileURLToPath(path))));
    } else {
      const cleanup = await latest.removeOrphanFiles({ dryRun: false });
      assert.deepEqual(cleanup.deleted.sort(), listedOrphans);
      for (const path of orphans) {
        await assert.rejects(access(fileURLToPath(path)), { code: 'ENOENT' });
      }
    }
    await Promise.all(
      [...protectedFiles, outside].map((path) => access(fileURLToPath(path))),
    );
    assert.deepEqual(await Array.fromAsync(latest.scan({ ref: 'saved' })), [
      { id: 1n },
    ]);
    assert.deepEqual(
      (await Array.fromAsync(latest.scan())).map((row) => row.id).sort(),
      [1n, 2n],
    );
    await assert.rejects(
      latest.removeOrphanFiles({ location: dir }),
      /within the table/,
    );
  },
);

test(
  'orphan cleanup stops for a concurrent table commit and skips a replaced local file',
  { skip: deno },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-orphan-race-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const table = await LocalTable.create(dir, schema);
    const path = join(dir, 'orphan.parquet');
    const location = await oldFile(path);
    const list = await Array.fromAsync(localFileIO.listFiles(dir));
    const candidate = list.find((file) => file.path === location);
    assert.ok(candidate);
    await assert.rejects(
      table.removeOrphanFiles({
        dryRun: false,
        inventory: (async function* () {
          await table.updateProperties({ newer: 'yes' });
          yield candidate;
        })(),
      }),
      CommitConflictError,
    );
    await access(path);
    const replacement = path + '.replacement';
    await oldFile(replacement);
    await rename(replacement, path);
    const changed = await table.removeOrphanFiles({
      dryRun: false,
      inventory: [candidate],
    });
    assert.deepEqual(changed.skipped, [location]);
    await access(path);
    const current = await table.refresh();
    const noGc = await current.updateProperties({ 'gc.enabled': 'false' });
    await assert.rejects(
      noGc.removeOrphanFiles({ dryRun: false }),
      /gc.enabled=true/,
    );
    assert.deepEqual((await noGc.removeOrphanFiles()).candidates, [location]);
  },
);

test('Deno preserves a same-size rewrite of a listed orphan', {
  skip: !deno,
}, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-orphan-rewrite-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(dir, schema);
  const path = join(dir, 'orphan.parquet');
  const location = await oldFile(path);
  const files = await Array.fromAsync(localFileIO.listFiles(dir));
  const candidate = files.find((file) => file.path === location);
  assert.ok(candidate);

  await writeFile(path, 'overwritten');
  await utimes(path, old, old);
  await assert.rejects(table.removeOrphanFiles({
    dryRun: false,
    inventory: [candidate],
  }), conditionalDelete);
  assert.equal(await readFile(path, 'utf8'), 'overwritten');
});

test(
  'SQLite orphan cleanup preserves the catalog pointer and rejects staged cleanup',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-orphans-'));
    const catalog = await SQLiteCatalog.open(join(dir, 'catalog.db'), {
      warehouse: join(dir, 'warehouse'),
    });
    t.after(async () => {
      catalog.close();
      await rm(dir, { recursive: true, force: true });
    });
    const id = { namespace: ['test'], name: 'table' };
    await catalog.createNamespace(id.namespace);
    const table = await catalog.createTable(id, schema);
    const root = fileURLToPath(table.metadata.location);
    await mkdir(join(root, 'data'), { recursive: true });
    const orphan = await oldFile(join(root, 'data', 'old.parquet'));
    await assert.rejects(
      table.transaction((tx) => tx.table.removeOrphanFiles({ dryRun: false })),
      /committed table/,
    );
    const cleanup = table.removeOrphanFiles({
      dryRun: false,
      trustedLocation: root,
    });
    if (deno) {
      await assert.rejects(cleanup, conditionalDelete);
      await access(fileURLToPath(orphan));
    } else {
      assert.deepEqual((await cleanup).deleted, [orphan]);
    }
    assert.equal(
      (await catalog.loadTable(id)).metadataLocation,
      table.metadataLocation,
    );
  },
);

test(
  'REST orphan cleanup paginates and sends conditional deletes for each cloud backend',
  async (t) => {
    const keys = [
      'warehouse/events/old&file.parquet',
      'warehouse/events/changed.parquet',
    ];
    const date = old.toUTCString();
    const targets = {
      s3: 's3://bucket/warehouse/events',
      gcs: 'gs://bucket/warehouse/events',
      azure: 'abfss://bucket@account.dfs.core.windows.net/warehouse/events',
    };
    for (const [provider, location] of Object.entries(targets)) {
      await t.test(provider, async (sub) => {
        const pending = [];
        const storage = createServer((req, res) => {
          const url = new URL(req.url, 'http://storage.invalid');
          const query = url.searchParams;
          pending.push({
            method: req.method,
            path: decodeURIComponent(url.pathname),
            query,
            match: req.headers['if-match'],
          });
          const second =
            query.has('continuation-token') ||
            query.has('pageToken') ||
            query.has('marker');
          const key = keys[Number(second)];
          if (req.method === 'GET') {
            if (provider === 's3') {
              res.setHeader('Content-Type', 'application/xml');
              const item = key.replaceAll('&', '&amp;');
              return res.end(
                `<ListBucketResult><IsTruncated>${!second
                  }</IsTruncated><Contents><Key>${item}</Key><LastModified>${old
                  .toISOString()}</LastModified><ETag>"etag"</ETag></Contents>${
                  second ? ''
                  : '<NextContinuationToken>next</NextContinuationToken>'
                  }</ListBucketResult>`,
              );
            }
            if (provider === 'gcs') {
              res.setHeader('Content-Type', 'application/json');
              return res.end(
                JSON.stringify({
                  items: [
                    {
                      name: key,
                      updated: old.toISOString(),
                      generation: '9007199254740993',
                      metageneration: '2',
                    },
                  ],
                  ...(second ? {} : { nextPageToken: 'next' }),
                }),
              );
            }
            const item = key.replaceAll('&', '&amp;');
            return res.end(
              '<EnumerationResults><Blobs><Blob><Name>' +
                `${item}` +
                '</Name><Properties><Last-Modified>' +
                `${date}` +
                '</Last-Modified><Etag>0x123</Etag></Properties></Blob></Blob' +
                's><NextMarker>' +
                `${second ? '' : 'next'}` +
                '</NextMarker></EnumerationResults>',
            );
          }
          if (req.method === 'HEAD') {
            return res
              .writeHead(200, { 'last-modified': date, etag: '"etag"' })
              .end();
          }
          if (url.pathname.endsWith('changed.parquet')) {
            return res.writeHead(412).end();
          }
          return res.writeHead(provider === 'azure' ? 202 : 204).end();
        });
        storage.listen(0, '127.0.0.1');
        sub.after(
          () =>
            new Promise((resolve, reject) =>
              storage.close((error) => (error ? reject(error) : resolve())),
            ),
        );
        await once(storage, 'listening');
        const endpoint = 'http://127.0.0.1:' + storage.address().port;
        const io = {
          s3: {
            endpoint,
            pathStyle: true,
            credentials: { accessKeyId: 'key', secretAccessKey: 'secret' },
          },
          gcs: { endpoint, anonymous: true },
          azure: {
            endpoints: { 'account.dfs.core.windows.net': endpoint },
            anonymous: true,
          },
        };
        const metadata = createMetadata(location, schema);
        let loads = 0;
        const catalog = await RestCatalog.connect('http://catalog.invalid', {
          [provider]: io[provider],
          async fetch(url) {
            if (url.pathname === '/v1/config') {
              return json({});
            }
            loads++;
            return json({
              metadata,
              'metadata-location': location + '/metadata/current.metadata.json',
            });
          },
        });
        const id = { namespace: ['test'], name: 'events' };
        await assert.rejects(catalog.removeOrphanFiles(id, { dryRun: false }), {
          icebergCode: 'INVALID_ARGUMENT',
        });
        await assert.rejects(catalog.removeOrphanFiles(id, {
          dryRun: false,
          trustedLocation: location + '/other-table',
        }), {
          icebergCode: 'ACCESS_DENIED',
        });
        assert.deepEqual(pending, []);

        const previousLoads = loads;
        const result = await catalog.removeOrphanFiles(
          id,
          { dryRun: false, trustedLocation: location },
        );
        const paths = keys.map(
          (key) => location.slice(0, -'/warehouse/events'.length) + '/' + key,
        );
        assert.deepEqual(result.candidates, paths);
        assert.deepEqual(result.deleted, [paths[0]]);
        assert.deepEqual(result.skipped, [paths[1]]);
        assert.equal(loads - previousLoads, 2);
        const requests = pending.filter((request) => request.method === 'GET');
        assert.deepEqual(
          requests.map((request) => request.query.get('prefix')),
          ['warehouse/events/', 'warehouse/events/'],
        );
        const deletions = pending.filter(
          (request) => request.method === 'DELETE',
        );
        assert.equal(deletions.length, 2);
        assert.ok(deletions[0].path.endsWith(keys[0]));
        if (provider === 'gcs') {
          assert.ok(
            deletions.every(
              (request) =>
                request.query.get('ifGenerationMatch') === '9007199254740993' &&
                request.query.get('ifMetagenerationMatch') === '2',
            ),
          );
        } else {
          assert.deepEqual(
            deletions.map((request) => request.match),
            Array(2).fill(provider === 's3' ? '"etag"' : '"0x123"'),
          );
        }
      });
    }
  },
);
