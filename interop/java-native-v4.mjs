import assert from 'node:assert/strict';
import { execFile as execute } from 'node:child_process';
import {
  mkdir, mkdtemp, readFile, rm, stat, writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { delimiter, join, sep } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { IcebergTable } from '../dist/index.js';
import { LocalTable } from '../dist/entrypoints/table.js';
import { encodeParquet } from '../dist/entrypoints/parquet.js';
import { localFileIO } from '../dist/entrypoints/storage.js';
import { decodeV4Manifest, encodeV4Manifest }
  from '../dist/manifests/v4/codec.js';
import { parseIcebergJson, stringifyIcebergJson }
  from '../dist/metadata/json.js';

const execFile = promisify(execute);

// Derive the spec-required size from each Java-written root manifest.
async function completeJavaRootManifestSizes(
  metadataLocationFile,
  tableDirectory,
) {
  const metadataLocation = (await readFile(
    metadataLocationFile, 'utf8',
  )).trim();
  const metadataPath = metadataLocation.startsWith('file:')
    ? fileURLToPath(new URL(metadataLocation))
    : metadataLocation;
  const metadata = parseIcebergJson(await readFile(metadataPath, 'utf8'));
  assert.ok(
    metadata && typeof metadata === 'object' && !Array.isArray(metadata),
  );
  assert.ok(Array.isArray(metadata.snapshots));
  const root = pathToFileURL(tableDirectory + sep).href;

  for (const snapshot of metadata.snapshots) {
    const manifest = snapshot['root-manifest'];
    if (typeof manifest !== 'string') {
      continue;
    }
    const manifestPath = fileURLToPath(new URL(manifest, root));
    const actualSize = BigInt((await stat(manifestPath)).size);
    const reportedSize = snapshot['root-size-in-bytes'];
    if (reportedSize === undefined) {
      snapshot['root-size-in-bytes'] = actualSize;
    } else {
      assert.equal(BigInt(reportedSize), actualSize);
    }
  }

  await writeFile(metadataPath, stringifyIcebergJson(metadata, 2));
  return metadataLocation;
}

test('exchanges native v4 roots, Parquet rows, and deletion vectors', async (
  t,
) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-native-v4-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  let table = await LocalTable.create(join(directory, 'ts'), schema, {
    formatVersion: 4,
  });
  const inputPath = pathToFileURL(join(directory, 'ts', 'tenant:rows.parquet'));
  await writeFile(inputPath, encodeParquet(schema, [{ id: 1 }, { id: 2 }]));
  const importFile = await table.describeDataFile(inputPath.href);
  table = await table.appendFiles([importFile]);
  const append = table.metadataLocation;
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 0n }]);

  const appendRootPath = new URL(table.metadata.snapshots[0]['root-manifest']);
  const appendRoot = await decodeV4Manifest(await readFile(appendRootPath));
  const [leaf] = appendRoot.files;
  assert.equal(leaf.tracking.fileSequenceNumber, 1n);
  await writeFile(appendRootPath, encodeV4Manifest([{
    ...leaf,
    tracking: { ...leaf.tracking, dataSequenceNumber: 0n },
    manifestInfo: { ...leaf.manifestInfo, minSequenceNumber: 0n },
  }], appendRoot));
  const appended = await IcebergTable.fromMetadata(append);
  const [task] = await appended.planFiles();
  assert.equal(task.dataSequenceNumber, 0n);
  assert.equal(task.fileSequenceNumber, 0n);

  let upgraded = await LocalTable.create(join(directory, 'upgraded'), schema, {
    formatVersion: 2,
  });
  upgraded = await upgraded.append([{ id: 3 }, { id: 4 }]);
  upgraded = await upgraded.upgrade(4);
  upgraded = await upgraded.updatePartitionSpec([
    { name: 'by_id', 'source-id': 1, transform: 'identity' },
  ]);
  upgraded = await upgraded.append([{ id: 5 }, { id: 6 }]);
  const inheritedMetadata = upgraded.metadataLocation;
  const snapshot = upgraded.metadata.snapshots.at(-1);
  const inheritedRoot = await decodeV4Manifest(
    await localFileIO.read(snapshot['root-manifest']),
  );
  assert.ok(inheritedRoot.files.some((file) =>
    file.manifestInfo?.formatVersion === 0 && file.tracking.firstRowId === 0n
  ));
  upgraded = await upgraded.rewriteManifests({ refreshStatistics: true });
  const removed = (await upgraded.planFiles()).find(
    ({ file }) => file.partition.by_id === 5,
  );
  assert.ok(removed);
  upgraded = await upgraded.removeFiles([removed.file.path]);

  let withLegacyDeletes = await LocalTable.create(
    join(directory, 'legacy-deletes'), schema, { formatVersion: 2 },
  );
  withLegacyDeletes = await withLegacyDeletes.append([{ id: 8 }, { id: 9 }]);
  withLegacyDeletes = await withLegacyDeletes.deleteEqual(['id'], [{ id: 8 }]);
  withLegacyDeletes = await withLegacyDeletes.upgrade(4);
  withLegacyDeletes = await withLegacyDeletes.append([{ id: 10 }]);
  withLegacyDeletes = await withLegacyDeletes.rewriteManifests({
    refreshStatistics: true,
  });
  const rows = await Array.fromAsync(withLegacyDeletes.scan());
  assert.deepEqual(rows.map(({ id }) => id).sort((a, b) => a - b), [9, 10]);
  const legacyDeleteRoot = await decodeV4Manifest(await localFileIO.read(
    withLegacyDeletes.metadata.snapshots.at(-1)['root-manifest'],
  ));
  assert.ok(legacyDeleteRoot.files.some((file) =>
    file.contentType === 4 && file.manifestInfo?.formatVersion === 0
  ));

  const finalized = await withLegacyDeletes.finalizeV4Upgrade();
  const finalRoot = await decodeV4Manifest(await localFileIO.read(
    finalized.metadata.snapshots.at(-1)['root-manifest'],
  ));
  assert.equal(finalRoot.files.some((file) =>
    file.manifestInfo?.formatVersion === 0
  ), false);

  let evolved = await LocalTable.create(join(directory, 'reserved'), schema, {
    formatVersion: 4,
    partitionSpec: { 'spec-id': 0, fields: [{
      name: 'bucketed_id',
      'source-id': 1,
      'field-id': 9999,
      transform: 'bucket[4]',
    }] },
  });
  evolved = await evolved.updatePartitionSpec([
    { name: 'by_id', 'source-id': 1, transform: 'identity' },
  ]);
  assert.equal(evolved.metadata['last-partition-id'], 200_000_000);
  evolved = await evolved.append([{ id: 14 }, { id: 15 }]);

  const fixture = fileURLToPath(new URL(
    './java-native-v4/NativeV4.java', import.meta.url,
  ));
  const java = process.env.JAVA_HOME
    ? join(process.env.JAVA_HOME, 'bin/java')
    : 'java';
  const javac = process.env.JAVA_HOME
    ? join(process.env.JAVA_HOME, 'bin/javac')
    : 'javac';
  const classpath = process.env.ICEBERG_NATIVE_V4_CLASSPATH;
  assert.ok(
    classpath, 'Set ICEBERG_NATIVE_V4_CLASSPATH with the fixture build',
  );
  const javaDirectory = join(directory, 'java');
  const classes = join(directory, 'classes');
  await mkdir(classes);
  try {
    await execFile(javac, ['-cp', classpath, '-d', classes, fixture]);
    await execFile(java, [
      '-cp', classpath + delimiter + classes, 'org.apache.iceberg.NativeV4',
      append, table.metadataLocation,
      inheritedMetadata, upgraded.metadataLocation,
      withLegacyDeletes.metadataLocation, javaDirectory,
      evolved.metadataLocation, finalized.metadataLocation,
    ]);
  } catch (error) {
    throw new Error(error.stderr || error.stdout || error.message);
  }
  const location = await completeJavaRootManifestSizes(
    join(javaDirectory, 'metadata-location.txt'), javaDirectory,
  );
  const reader = await IcebergTable.fromMetadata(location);
  assert.ok(reader.metadata.snapshots.at(-1)['root-manifest']);
  const timestamp = (table) =>
    BigInt(table.metadata.snapshots.at(-1)['timestamp-ms']) * 1000n;
  const lineage = (id, rowId, table) => ({
    id, _row_id: rowId, _last_updated_sequence_number: 1n,
    _last_updated_timestamp: timestamp(table),
  });
  assert.deepEqual(await Array.fromAsync(reader.scan({ lineage: true })), [
    lineage(7, 0n, reader), lineage(8, 1n, reader),
  ]);
  const vectorLocation = await completeJavaRootManifestSizes(
    join(javaDirectory, 'vector-metadata-location.txt'), javaDirectory,
  );
  const withVector = await IcebergTable.fromMetadata(vectorLocation);
  assert.deepEqual(await Array.fromAsync(withVector.scan({ lineage: true })), [
    lineage(8, 1n, withVector),
  ]);
  const upgradedDirectory = join(javaDirectory, 'upgraded');
  const upgradedLocation = await completeJavaRootManifestSizes(
    join(upgradedDirectory, 'metadata-location.txt'), upgradedDirectory,
  );
  const javaUpgrade = await IcebergTable.fromMetadata(upgradedLocation);
  assert.ok(javaUpgrade.metadata.snapshots.at(-1)['root-manifest']);
  const visible = await Array.fromAsync(javaUpgrade.scan({ lineage: true }));
  assert.deepEqual(visible.sort((a, b) => a.id - b.id), [
    lineage(12, 1n, javaUpgrade),
    { id: 13, _row_id: 2n, _last_updated_sequence_number: 3n,
      _last_updated_timestamp: timestamp(javaUpgrade) },
  ]);
});
