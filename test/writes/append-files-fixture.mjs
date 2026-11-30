import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  encodeManifest, encodeManifestList, EntryStatus, ManifestContent,
} from '../../dist/entrypoints/manifests.js';
import { selectSnapshot } from '../../dist/entrypoints/metadata.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};

const firstSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};

const row = (id, region) => ({ id: BigInt(id), region });

const sorted = (rows) => rows.sort((left, right) => Number(left.id - right.id));

async function paths(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-external-files-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return { root, table: join(root, 'warehouse') };
}

async function replaceImportedV2FileCount(table, schema, recordCount) {
  const metadata = structuredClone(table.metadata);
  const snapshot = selectSnapshot(metadata);
  const [manifest] = await loadSnapshotManifests(
    localFileIO, snapshot, metadata,
  );
  const [spec] = metadata['partition-specs'];
  const [{ file }] = await table.planFiles();
  const bytes = encodeManifest(
    { version: 2, schema, spec, content: ManifestContent.Data },
    [{
      status: EntryStatus.Added,
      snapshotId: null,
      dataSequenceNumber: null,
      fileSequenceNumber: null,
      file: { ...file, recordCount },
    }],
  );
  await writeFile(new URL(manifest.path), bytes);
  await writeFile(new URL(snapshot['manifest-list']), encodeManifestList(
    2, snapshot['snapshot-id'], undefined, snapshot['sequence-number'],
    [{ ...manifest, length: BigInt(bytes.length), addedRowsCount: recordCount }],
  ));
  return LocalTable.open(table.directory);
}

export { firstSpec, paths, replaceImportedV2FileCount, row, schema, sorted };
