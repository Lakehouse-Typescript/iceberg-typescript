import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PositionSet } from '../../dist/deletes/position-set.js';
import { decodeParquet } from '../../dist/entrypoints/parquet.js';
import { createMetadata } from '../../dist/index.js';
import { positionSchema } from '../../dist/scan/deletes.js';
import { preparePositionDeleteFiles }
  from '../../dist/write/delete/position-files.js';

test('rolls Parquet position deletes with exact 64-bit bounds and UTF-8 path order',
  async () => {
    const target = 4096n;
    const table = createMetadata('file:///warehouse', {
      'schema-id': 0,
      type: 'struct',
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    }, {
      formatVersion: 2,
      properties: {
        'write.delete.target-file-size-bytes': String(target),
        'write.delete.parquet.compression-codec': 'uncompressed',
        'write.delete.parquet.encoding.column.pos': 'plain',
        'write.delete.parquet.page-row-limit': '73',
      },
    });
    // UTF-16 sorting would reverse these paths.
    const paths = ['file:///\ue000.parquet', 'file:///\u{10000}.parquet'];
    const high = 1n << 53n;
    const positions = [
      0n, 65535n, 65536n,
      ...Array.from({ length: 800 }, (_, i) => high + BigInt(i)),
      (1n << 63n) - 2n,
    ];
    const entries = new Map(paths.toReversed().map((path) => [path, {
      task: { specId: 0, file: { path, partition: {} } },
      values: PositionSet.from([...positions.toReversed(), high + 1n]),
    }]));
    const writes = new Map();
    const result = await preparePositionDeleteFiles(
      { async write(path, bytes) { writes.set(path, bytes); } },
      table, table.location, new Map([[0, table['partition-specs'][0]]]),
      entries, { format: 'parquet' }, undefined, true,
    );
    const [{ files }] = result.groups;
    assert.ok(files.length > 2);
    assert.equal(writes.size, files.length);
    assert.equal(result.stagedFile, undefined);
    const actual = [];
    for (const file of files) {
      assert.ok(file.fileSize <= target);
      const rows = await decodeParquet(writes.get(file.path), positionSchema);
      assert.equal(file.recordCount, BigInt(rows.length));
      const first = rows[0];
      const last = rows.at(-1);
      if (first.file_path === last.file_path) {
        assert.equal(file.referencedDataFile, first.file_path);
        for (const [bounds, row] of [
          [file.lowerBounds, first], [file.upperBounds, last],
        ]) {
          assert.equal(Buffer.from(bounds.get(2147483546)).toString(),
            row.file_path);
          assert.equal(Buffer.from(bounds.get(2147483545)).readBigInt64LE(),
            row.pos);
        }
      } else {
        assert.equal(file.referencedDataFile, null);
        assert.equal(file.lowerBounds, null);
        assert.equal(file.upperBounds, null);
      }
      actual.push(...rows);
    }
    assert.deepEqual(actual, paths.flatMap((path) =>
      positions.map((pos) => ({ file_path: path, pos })),
    ));
  },
);
