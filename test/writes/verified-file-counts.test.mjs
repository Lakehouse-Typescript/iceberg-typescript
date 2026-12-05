import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { encodeRows } from '../../dist/entrypoints/avro.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { encodeOrc } from '../../dist/orc/write/index.js';
import {
  encodeManifest, EntryStatus, FileContent,
} from '../../dist/entrypoints/manifests.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { paths, replaceImportedV2FileCount, row, schema }
  from './append-files-fixture.mjs';

const spec = { 'spec-id': 0, fields: [] };
const rows = [row(10, 'west'), row(11, 'west')];
const writers = {
  AVRO: () =>
    encodeRows(schema, [row(10, 'w'.repeat(128 * 1024)), rows[1]], {
      codec: 'null',
    }),
  PARQUET: () => encodeParquet(schema, rows),
  ORC: () => encodeOrc(schema, rows).bytes,
};

for (const [format, encode] of Object.entries(writers)) {
  for (const formatVersion of [2, 3]) {
    test(`rejects incorrect ${format} row counts on v${formatVersion} imports`,
      async (t) => {
        const { root, table: location } = await paths(t);
        const table = await LocalTable.create(location, schema, {
          formatVersion,
        });
        const path = join(root, 'external.' + format.toLowerCase());
        await writeFile(path, encode());
        const file = await table.describeDataFile(path);
        const manifest = join(root, 'external.avro.manifest');
        for (const recordCount of [0n, 1n, 3n]) {
          const wrong = { ...file, recordCount, content: FileContent.Data };
          await writeFile(manifest, encodeManifest({
            version: formatVersion, schema, spec, content: FileContent.Data,
          }, [{
            status: EntryStatus.Added,
            snapshotId: null,
            dataSequenceNumber: null,
            fileSequenceNumber: null,
            file: wrong,
          }]));
          const message = /Unexpected row count .*expected [013], found 2/;
          await assert.rejects(table.appendFiles([wrong]), message);
          await assert.rejects(table.appendManifests([manifest]), message);
          await assert.rejects(
            table.rowDelta({ addDataFiles: [wrong] }), message,
          );
          const refreshed = await table.refresh();
          assert.equal(refreshed.metadataLocation, table.metadataLocation);
          assert.equal(
            refreshed.metadata['next-row-id'],
            formatVersion === 3 ? 0n : undefined,
          );
        }
        const imported = await table.appendFiles([file]);
        const appended = await imported.append([row(20, 'east')]);
        assert.equal(await appended.countRows(), 3n);
        if (formatVersion === 3) {
          assert.deepEqual(
            (await Array.fromAsync(appended.scan({ lineage: true })))
              .map((item) => item._row_id).sort(),
            [0n, 1n, 2n],
          );
        }
      },
    );
  }
}

for (const merge of [false, true]) {
  test(
    `checks inherited counts after a v2 upgrade with manifest merging ${merge}`,
    async (t) => {
      const { root, table: location } = await paths(t);
      let table = await LocalTable.create(location, schema, {
        formatVersion: 2,
        properties: {
          'commit.manifest-merge.enabled': String(merge),
          'commit.manifest.min-count-to-merge': '1',
        },
      });
      const path = join(root, 'external.avro');
      await writeFile(path, encodeRows(schema, rows));
      const file = await table.describeDataFile(path);
      table = await table.appendFiles([file]);
      table = await replaceImportedV2FileCount(table, schema, 1n);
      table = await table.upgrade(3);
      await assert.rejects(
        table.append([row(20, 'east')]),
        /Unexpected row count .*expected 1, found 2/,
      );
      const refreshed = await table.refresh();
      assert.equal(refreshed.metadataLocation, table.metadataLocation);
      assert.equal(refreshed.metadata['next-row-id'], 0n);
      const removed = await table.removeFiles([file.path]);
      const appended = await removed.append([row(20, 'east')]);
      const [result] = await Array.fromAsync(appended.scan({ lineage: true }));
      assert.equal(result._row_id, 0n);
    },
  );
}
