import assert from 'node:assert/strict';
import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeManifestList } from '../../../dist/entrypoints/manifests.js';
import {
  IcebergTable,
  RestCatalog,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import { loadSnapshotManifests } from
  '../../../dist/manifests/snapshot-manifests.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';
import { rows, schema } from '../count-rows-fixture.mjs';

test(
  'counts definite Parquet files from manifest metrics across versions and schema promotion',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-file-metrics-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const input = Array.from({ length: 12 }, (_, id) => ({
      id,
      label: id % 3 ? 'known' : null,
    }));
    const initial = {
      ...schema,
      fields: [{ ...schema.fields[0], type: 'int' }, schema.fields[1]],
    };
    for (const formatVersion of [1, 2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(dir, String(formatVersion)),
        initial,
        {
          formatVersion,
          ...(encryption && {
            properties: { 'encryption.key-id': fixtureMasterKeyId },
          }),
        },
      );
      table = await table.append(input, { maxRowsPerFile: 4, encryption });
      const snapshotId = table.metadata['current-snapshot-id'];
      const [before, boundary, matching] = (
        await table.planFiles({ encryption })
      )
        .map((task) => task.file)
        .sort(
          (a, b) =>
            a.lowerBounds.get(1).readInt32LE() -
            b.lowerBounds.get(1).readInt32LE(),
        );
      assert.equal(matching.lowerBounds.get(1).length, 4);
      const seen = new Set();
      const paths = new Set([before.path, boundary.path, matching.path]);
      const io = {
        ...localFileIO,
        read(path, ...args) {
          if (paths.has(path)) {
            seen.add(path);
          }
          return localFileIO.read(path, ...args);
        },
        readRange(path, ...args) {
          if (paths.has(path)) {
            seen.add(path);
          }
          return localFileIO.readRange(path, ...args);
        },
      };
      table = await table.updateSchema(schema);
      if (formatVersion > 1) {
        table = await table.deletePositions(
          [{ path: matching.path, position: 1n }],
          { encryption },
        );
        table = await table.deletePositions(
          [
            { path: matching.path, position: 1n },
            { path: boundary.path, position: 2n },
          ],
          { encryption },
        );
      }
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const where = { op: 'gte', column: 'id', value: 6n };
      const options = {
        encryption,
        where,
        fileConcurrency: 3,
        rowGroupConcurrency: 2,
      };
      assert.equal(
        await opened.countRows(options),
        formatVersion === 1 ? 6n : 4n,
      );
      assert.deepEqual(seen, new Set([boundary.path]));

      const client = await RestCatalog.connect('http://catalog.invalid', {
        async fetch(url) {
          return new Response(
            stringifyIcebergJson(
              url.pathname === '/v1/config'
                ? {}
                : {
                    metadata: table.metadata,
                    'metadata-location': table.metadataLocation,
                  },
            ),
          );
        },
        fileIO: () => io,
      });
      seen.clear();
      assert.equal(
        await client.countRows(
          { namespace: ['ns'], name: 'metrics' },
          { ...options, snapshotId, where: { ...where, value: 8 } },
        ),
        4n,
      );
      assert.equal(seen.size, 0);

      if (formatVersion === 1) {
        continue;
      }
      table = await table.deleteEqual(['id'], [{ id: 8n }], { encryption });
      const withEquality = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      seen.clear();
      assert.equal(await withEquality.countRows(options), 3n);
      assert.ok(
        seen.has(matching.path),
        'Equality deletes require reading a definite file',
      );
    }
  },
);

test(
  'counts added and existing rows from one manifest list for local and client-planned REST tables',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-manifest-list-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    for (const formatVersion of [1, 2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(dir, String(formatVersion)),
        schema,
        {
          formatVersion,
          ...(encryption && {
            properties: { 'encryption.key-id': fixtureMasterKeyId },
          }),
        },
      );
      table = await table.append(rows, { encryption, maxRowsPerFile: 2 });
      table = await table.append([{ id: 5n, label: null }], { encryption });
      table = await table.deleteWhere(
        { op: 'lte', column: 'id', value: 2n },
        { encryption },
      );
      const metadata = structuredClone(table.metadata);
      const snapshot = selectSnapshot(metadata);
      const list = snapshot['manifest-list'];
      const manifests = await loadSnapshotManifests(
        localFileIO,
        snapshot,
        metadata,
        encryption,
      );
      assert.ok(manifests.some((manifest) => manifest.addedRowsCount > 0n));
      assert.ok(manifests.some((manifest) => manifest.existingRowsCount > 0n));
      assert.ok(manifests.some((manifest) => manifest.deletedRowsCount > 0n));
      assert.ok(manifests.every((manifest) => manifest.content === 0));
      const reads = [];
      const io = {
        read(path, signal) {
          reads.push(path);
          assert.equal(path, list);
          return localFileIO.read(path, signal);
        },
      };
      const opened = IcebergTable.fromMetadataJson(
        stringifyIcebergJson(metadata),
        table.metadataLocation,
        io,
      );
      assert.equal(await opened.countRows({ encryption }), 3n);
      assert.deepEqual(reads.splice(0), [list]);
      const catalog = await RestCatalog.connect('http://catalog.invalid', {
        async fetch(url) {
          const body =
            url.pathname === '/v1/config'
              ? {}
              : { metadata, 'metadata-location': table.metadataLocation };
          return new Response(stringifyIcebergJson(body));
        },
        fileIO: () => io,
      });
      assert.equal(
        await catalog.countRows(
          { namespace: ['ns'], name: 'count' },
          { encryption },
        ),
        3n,
      );
      assert.deepEqual(reads, [list]);
    }
  },
);

test(
  'falls back for missing v1 manifest-list totals without rereading the list',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-count-v1-list-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const table = await (
      await LocalTable.create(dir, schema, { formatVersion: 1 })
    ).append(rows);
    const metadata = structuredClone(table.metadata);
    const snapshot = selectSnapshot(metadata);
    const list = snapshot['manifest-list'];
    const [manifest] = await loadSnapshotManifests(
      localFileIO, snapshot, metadata,
    );
    const bytes = encodeManifestList(
      1,
      snapshot['snapshot-id'],
      undefined,
      0n,
      [{ ...manifest, addedRowsCount: null }],
    );
    const reads = [];
    const opened = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(metadata),
      table.metadataLocation,
      {
        async read(path) {
          reads.push(path);
          return path === list ? bytes : localFileIO.read(path);
        },
      },
    );
    assert.equal(await opened.countRows(), 4n);
    assert.deepEqual(reads, [list, manifest.path]);
    const local = await IcebergTable.fromMetadata(table.metadataLocation);
    assert.equal(await local.countRows(), 4n);
    await writeFile(new URL(list), bytes);
    const reopened = await IcebergTable.fromMetadata(table.metadataLocation);
    assert.equal(await reopened.countRows(), 4n);
    await writeFile(new URL(list), Buffer.from('invalid manifest list'));
    await assert.rejects(
      (await IcebergTable.fromMetadata(table.metadataLocation)).countRows(),
    );
  },
);

test(
  'fresh local counts revalidate a same-size manifest-list replacement',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-count-replaced-list-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const table = await (
      await LocalTable.create(directory, schema)
    ).append(rows);
    const snapshot = selectSnapshot(table.metadata);
    const snapshotId = snapshot['snapshot-id'];
    const list = snapshot['manifest-list'];
    const original = await readFile(new URL(list));
    const opened = await IcebergTable.fromMetadata(table.metadataLocation);
    assert.equal(await opened.countRows(), 4n);
    assert.equal(await opened.countRows({ snapshotId }), 4n);
    assert.equal(
      await (
        await IcebergTable.fromMetadata(table.metadataLocation)
      ).countRows({ snapshotId }),
      4n,
    );

    const missingSpec = {
      ...table.metadata,
      'partition-specs': [{ 'spec-id': 5, fields: [] }],
      'default-spec-id': 5,
    };
    const other = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(missingSpec),
      table.metadataLocation,
    );
    await assert.rejects(
      other.countRows({ snapshotId }),
      /Unknown manifest partition spec 0/,
    );

    const replacement = new URL(list + '.new');
    const invalid = Buffer.from(original);
    invalid[0] ^= 1;
    await writeFile(replacement, invalid);
    await rename(replacement, new URL(list));
    await assert.rejects(
      (await IcebergTable.fromMetadata(table.metadataLocation)).countRows({
        snapshotId,
      }),
      /Avro/,
    );
    assert.equal(await opened.countRows({ snapshotId }), 4n);

    await writeFile(replacement, original);
    await rename(replacement, new URL(list));
    assert.equal(
      await (
        await IcebergTable.fromMetadata(table.metadataLocation)
      ).countRows(),
      4n,
    );
  },
);
