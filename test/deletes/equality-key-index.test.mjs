import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { equalKey, equalityKeyIndex }
  from '../../dist/deletes/equality-key-index.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

test(
  'equality indexes preserve exact null, byte, signed-zero and tuple keys',
  () => {
    const scalar = equalityKeyIndex(['double']).bind([(value) => value]);
    scalar.add(NaN);
    scalar.add(-0);
    scalar.add(null);
    assert.ok(scalar.has(NaN) && scalar.has(-0) && scalar.has(null));
    assert.equal(scalar.has(0), false);

    const reads = [0, 1, 2].map((index) => (row) => row[index]);
    const tuples = equalityKeyIndex(['long', 'string', 'string']).bind(reads);
    const prefix = 9_007_199_254_740_993n;
    tuples.add([prefix, 'ab', 'cde']);
    tuples.add([prefix, null, '']);
    assert.equal(tuples.has([prefix, 'abc', 'de']), false);
    assert.equal(tuples.has([prefix, '', null]), false);
    for (let i = 0; i < 9; i++) {
      tuples.add([prefix, String(i), '!']);
    }
    assert.ok(
      tuples.has([prefix, 'ab', 'cde']) && tuples.has([prefix, '6', '!']),
    );
    assert.equal(tuples.has([prefix + 1n, 'ab', 'cde']), false);

    const bytes = equalityKeyIndex(['fixed[2]']).bind([(value) => value]);
    const slab = Buffer.from([0xff, 0x81, 0x00, 0xff]);
    bytes.add(slab.subarray(1, 3));
    slab.fill(0);
    assert.ok(bytes.has(Uint8Array.of(0x81, 0x00)));
    assert.equal(bytes.has(Uint8Array.of(0x00, 0x00)), false);
  },
);

test(
  'shares the equality-delete key budget across files and cached reads',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-equality-key-budget-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const created = await LocalTable.create(dir, schema, { formatVersion: 2 });
    const original = await created.append([{ id: 1 }, { id: 2 }, { id: 3 }]);
    const one = await original.deleteEqual(['id'], [{ id: 1 }, { id: 1 }]);
    const small = { readLimits: { equalityDeleteKeyBytes: 120 } };
    assert.equal(await one.countRows(small), 2n);

    const two = await one.deleteEqual(['id'], [{ id: 2 }, { id: 2 }]);
    const larger = { readLimits: { equalityDeleteKeyBytes: 240 } };
    assert.equal(await two.countRows(larger), 1n);
    await assert.rejects(two.countRows(small), {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    assert.equal(await two.countRows(larger), 1n);
  },
);

test(
  'scans typed equality deletes across field promotion, projection, and file formats',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-key-index-scan-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const shape = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'group', type: 'int', required: true },
        {
          id: 3,
          name: 'detail',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 4, name: 'label', type: 'string', required: false }],
          },
        },
        { id: 5, name: 'token', type: 'binary', required: false },
      ],
    };
    const start = 9_007_199_254_740_993n;
    const labels = ['', '!', 'x:2', '🍵', '2:ab3:cde', '4:aaaa'];
    const input = Array.from({ length: 96 }, (_, index) => ({
      id: start + BigInt(index),
      group: index % 3,
      detail:
        index % 9 === 0
          ? null
          : { label: index % 5 === 0 ? null : labels[index % labels.length] },
      token: index % 13 === 0 ? null : Uint8Array.of(index, 0xff, index % 5),
    }));
    const keys = input
      .filter(
        (row) =>
          row.group === 2 && row.detail?.label != null && row.token != null,
      )
      .slice(0, 12)
      .map(({ group, detail, token }) => ({ group, detail, token }));
    const compound = (row) =>
      equalKey([row.group, row.detail?.label ?? null, row.token]);
    const removed = new Set(keys.map(compound));
    const keep = (row) =>
      row.id !== start &&
      row.id !== start + 71n &&
      row.id !== start + 95n &&
      !(row.group === 0 && row.detail?.label == null) &&
      !removed.has(compound(row));
    const expected = input.filter(keep).map((row) => row.id);
    const sortIds = (ids) =>
      ids.sort((a, b) => {
        if (a < b) {
          return -1;
        }
        if (a > b) {
          return 1;
        }
        return 0;
      });

    for (const formatVersion of [2, 3]) {
      const encryption = formatVersion === 3 ? fixtureEncryption : undefined;
      let table = await LocalTable.create(
        join(dir, String(formatVersion)),
        shape,
        {
          formatVersion,
          properties: {
            'write.parquet.page-row-limit': '4',
            ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
          },
        },
      );
      table = await table.append(input, { encryption, maxRowsPerFile: 24 });
      const initial = table.metadata['current-snapshot-id'];
      const last = (await table.planFiles({ encryption })).find(
        ({ file }) => file.upperBounds.get(1).readBigInt64LE() === start + 95n,
      );
      table = await table.deletePositions(
        [{ path: last.file.path, position: 23n }],
        { encryption },
      );
      table = await table.deleteEqual(
        ['id'],
        [{ id: start }, { id: start + 71n }],
        { format: 'parquet', encryption },
      );
      table = await table.deleteEqual(
        ['group', ['detail', 'label']],
        [{ group: 0, detail: null }],
        { format: 'avro', encryption },
      );
      table = await table.deleteEqual(
        ['group', ['detail', 'label'], 'token'],
        keys,
        { format: 'parquet', encryption },
      );
      table = await table.updateSchema({
        ...shape,
        fields: [
          shape.fields[0],
          { ...shape.fields[1], type: 'long' },
          { ...shape.fields[2], name: 'renamed' },
          shape.fields[3],
        ],
      });
      table = await table.append(
        [{ id: start, group: 0n, renamed: null, token: null }],
        { encryption },
      );

      const options = {
        encryption,
        columns: ['id'],
        fileConcurrency: 3,
        rowGroupConcurrency: 2,
      };
      const live = sortIds([...expected, start]);
      assert.equal(await table.countRows(options), BigInt(live.length));
      assert.equal(
        await table.countRows({ ...options, snapshotId: initial }),
        96n,
      );
      assert.deepEqual(
        sortIds(
          (
            await Array.fromAsync(table.scan({ ...options, lineage: true }))
          ).map((row) => row.id),
        ),
        live,
      );
      const where = { op: 'gt', column: 'id', value: start + 25n };
      const columns = await Array.fromAsync(
        table.scanColumns({ ...options, where, batchSize: 7 }),
      );
      assert.deepEqual(
        sortIds(columns.flatMap((batch) => batch.columns.id)),
        live.filter((id) => id > where.value),
      );
    }
  },
);
