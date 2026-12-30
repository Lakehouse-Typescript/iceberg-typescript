import { temporaryDirectory } from '../../runtime/test-files.mjs';
import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { decodeAvro } from '../../../dist/entrypoints/avro.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { readManifest } from '../../../dist/entrypoints/manifests.js';
import { selectSnapshot } from '../../../dist/entrypoints/metadata.js';
import { readManifestBytes } from '../../../dist/manifests/index.js';
import { loadSnapshotManifests } from
  '../../../dist/manifests/snapshot-manifests.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const codecProperty = 'write.manifest.compression-codec';
const levelProperty = 'write.manifest.compression-level';
const codecOf = (bytes) => decodeAvro(bytes).metadata['avro.codec'].toString();

const directory = (t) => temporaryDirectory(t, 'iceberg-manifest-compression-');

test(
  'compresses encrypted data and delete manifests with the codec active at each write',
  async (t) => {
    const dir = await directory(t);
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        'encryption.key-id': fixtureMasterKeyId,
        'commit.manifest.min-count-to-merge': '2',
        [codecProperty]: 'zstd',
        [levelProperty]: '2',
      },
    });
    const manifestCodecs = async (snapshotId) => {
      const snapshot = selectSnapshot(table.metadata, { snapshotId });
      const manifests = await loadSnapshotManifests(
        localFileIO,
        snapshot,
        table.metadata,
        encryption,
      );
      return Promise.all(
        manifests.map(async (manifest) => [
          manifest.content,
          codecOf(await readManifestBytes(localFileIO, manifest)),
        ]),
      );
    };
    table = await table.append([{ id: 1n }, { id: 2n }, { id: 3n }], {
      encryption,
    });
    const firstSnapshot = table.metadata['current-snapshot-id'];
    assert.deepEqual(await manifestCodecs(firstSnapshot), [[0, 'zstandard']]);
    table = await table.updateProperties({ [codecProperty]: 'SNAPPY' }, [
      levelProperty,
    ]);
    table = await table.deleteEqual(['id'], [{ id: 1n }], { encryption });
    table = await table.deleteEqual(['id'], [{ id: 2n }], { encryption });
    assert.deepEqual(await manifestCodecs(), [
      [0, 'zstandard'],
      [1, 'snappy'],
    ]);
    table = await table.updateProperties({ [codecProperty]: 'uncompressed' });
    table = await table.rewriteManifests({ encryption });
    assert.deepEqual(await manifestCodecs(), [
      [0, 'null'],
      [1, 'snappy'],
    ]);
    assert.deepEqual(await manifestCodecs(firstSnapshot), [[0, 'zstandard']]);
    assert.deepEqual(await Array.fromAsync(table.scan({ encryption })), [
      { id: 3n },
    ]);
  },
);

test(
  'sets the Deflate compression level on rewritten manifests and defaults to Java level 9',
  async (t) => {
    const dir = await directory(t);
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        [levelProperty]: '0',
        'write.avro.compression-codec': 'snappy',
      },
    });
    const rows = Array.from({ length: 32 }, (_, i) => ({ id: BigInt(i) }));
    table = await table.append(rows, { format: 'avro', maxRowsPerFile: 1 });
    const [{ file }] = await table.planFiles();
    assert.equal(codecOf(await localFileIO.read(file.path)), 'snappy');
    table = await table.rewriteManifests();
    const readCurrentManifest = async () => {
      const snapshot = selectSnapshot(table.metadata);
      assert.equal(
        codecOf(await localFileIO.read(snapshot['manifest-list'])),
        'deflate',
      );
      const [manifest] = await loadSnapshotManifests(
        localFileIO,
        snapshot,
        table.metadata,
      );
      const spec = table.metadata['partition-specs'].find(
        (spec) => spec['spec-id'] === manifest.partitionSpecId,
      );
      const bytes = await localFileIO.read(manifest.path);
      return { bytes, entries: [...readManifest(bytes, manifest, spec)] };
    };
    const noCompression = await readCurrentManifest();
    table = await (
      await table.updateProperties({
        [codecProperty]: 'gzip',
        [levelProperty]: '9',
      })
    ).rewriteManifests();
    const strongest = await readCurrentManifest();
    table = await (
      await table.updateProperties({}, [codecProperty, levelProperty])
    ).rewriteManifests();
    const defaults = await readCurrentManifest();
    assert.deepEqual(
      [noCompression, strongest, defaults].map(({ bytes }) => codecOf(bytes)),
      ['deflate', 'deflate', 'deflate'],
    );
    assert.ok(strongest.bytes.length < noCompression.bytes.length);
    assert.equal(defaults.bytes.length, strongest.bytes.length);
    assert.deepEqual(strongest.entries, noCompression.entries);
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
  },
);

test(
  'rejects invalid manifest compression without publishing files or snapshots',
  async (t) => {
    const dir = await directory(t);
    let table = await LocalTable.create(dir, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n }]);
    const snapshot = table.metadata['current-snapshot-id'];
    for (const [properties, message] of [
      [
        { [codecProperty]: 'brotli' },
        /Unsupported Avro compression codec brotli/,
      ],
      [
        { [codecProperty]: 'gzip', [levelProperty]: '10' },
        /Invalid compression level write\.manifest\.compression-level=10/,
      ],
      [
        { [codecProperty]: 'zstd', [levelProperty]: 'bad' },
        /Invalid compression level write\.manifest\.compression-level=bad/,
      ],
    ]) {
      table = await table.updateProperties(properties);
      const [data, metadata] = await Promise.all([
        readdir(join(dir, 'data')),
        readdir(join(dir, 'metadata')),
      ]);
      await assert.rejects(table.append([{ id: 2n }]), message);
      assert.deepEqual(await readdir(join(dir, 'data')), data);
      assert.deepEqual(await readdir(join(dir, 'metadata')), metadata);
      assert.equal(
        (await table.refresh()).metadata['current-snapshot-id'],
        snapshot,
      );
    }
  },
);
