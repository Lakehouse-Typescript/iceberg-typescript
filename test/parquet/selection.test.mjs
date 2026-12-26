import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  and, equal, greaterThanOrEqual, inSet, isNull, or,
} from 'iceberg-typescript/expressions';
import {
  decodeParquet, decodeParquetFile, decodeParquetFileRows, encodeParquet,
} from 'iceberg-typescript/parquet';
import { parquetMetadata } from './parquet-fixtures.mjs';
import { LocalTable } from 'iceberg-typescript/table';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'status', type: 'string', required: false },
    { id: 3, name: 'value', type: 'long', required: true },
  ],
};
const rows = Array.from({ length: 600 }, (_, id) => ({
  id, status: id % 5 === 0 ? null : 'ok', value: 9007199254740993n + BigInt(id),
}));

function range(bytes) {
  return {
    size: bytes.length,
    fetched: 0,
    async read(offset, length) {
      this.fetched += length;
      return bytes.subarray(offset, offset + length);
    },
  };
}

async function checkReaders(bytes, requested, options, expected) {
  assert.deepEqual(await decodeParquet(bytes, requested, options), expected);
  const file = range(bytes);
  assert.deepEqual(
    await decodeParquetFileRows(file, requested, options), expected,
  );
  assert.deepEqual(
    await Array.fromAsync(decodeParquetFile(file, requested, options)),
    expected,
  );
}

test('direct Parquet filters agree with an Iceberg table scan', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-where-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(dir, schema);
  const written = await table.append(rows, { format: 'parquet' });
  const options = {
    where: and(
      greaterThanOrEqual('id', 451),
      or(isNull('status'), inSet('id', [453, 467])),
    ),
    columns: ['value'],
    limit: 5n,
  };
  const expected = [453, 455, 460, 465, 467].map((id) => ({
    value: rows[id].value,
  }));
  assert.deepEqual(await Array.fromAsync(written.scan(options)), expected);
  const bytes = encodeParquet(schema, rows, {
    'write.parquet.row-group-size-bytes': '1024',
    'write.parquet.page-row-limit': '17',
  });
  await checkReaders(bytes, schema, {
    ...options, parquetRowGroupConcurrency: 3,
  }, expected);
});

test('filters on renamed, promoted and missing fields by ID', async () => {
  const requested = {
    ...schema,
    fields: [
      { ...schema.fields[0], name: 'key', type: 'long' },
      schema.fields[1],
      { id: 4, name: 'added', type: 'int', required: false },
    ],
  };
  const bytes = encodeParquet(schema, rows);
  await checkReaders(bytes, requested, {
    where: and(equal('key', 597n), isNull('added')), columns: ['status'],
  }, [{ status: 'ok' }]);
  await checkReaders(bytes, requested, {
    where: equal('key', 597n), columns: [],
  }, [{}]);
});

test('prunes nonmatching groups and counts only surviving rows', async () => {
  const input = Array.from({ length: 24000 }, (_, id) => ({
    id, status: 'order-' + id, value: BigInt(id),
  }));
  const bytes = encodeParquet(schema, input, {
    'write.parquet.compression-codec': 'uncompressed',
    'write.parquet.row-group-size-bytes': '4096',
  });
  const file = range(bytes);
  const options = { where: equal('id', 23001), limit: 1 };
  assert.deepEqual(await decodeParquetFileRows(file, schema, options),
    [input[23001]]);
  assert.ok(file.fetched > 0 && file.fetched < bytes.length / 3);
  const miss = range(bytes);
  assert.deepEqual(await decodeParquetFileRows(miss, schema, {
    where: equal('id', 99999), limit: 1,
  }), []);
  const footer = new DataView(bytes.buffer, bytes.byteOffset, bytes.length)
    .getUint32(bytes.length - 8, true);
  assert.equal(miss.fetched, 4 + footer + 8);
  const empty = range(bytes);
  assert.deepEqual(await decodeParquetFileRows(empty, schema, {
    ...options, limit: 0,
  }), []);
  assert.equal(empty.fetched, 0);
});

test('rejects invalid predicates and incompatible projection hooks', async () => {
  const file = range(encodeParquet(schema, rows));
  for (const options of [
    { where: equal('absent', 1) },
    { where: equal('id', 1), resolveSchema: () => schema },
    { columns: ['absent'] },
    { where: { op: 'invalid' } },
  ]) {
    await assert.rejects(decodeParquetFileRows(file, schema, options), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  assert.equal(file.fetched, 0);
});

test('keeps nested predicate fields out of the returned struct', async () => {
  const nested = {
    ...schema,
    fields: [
      schema.fields[0],
      {
        id: 4, name: 'event', required: false,
        type: { type: 'struct', fields: schema.fields.slice(1) },
      },
    ],
  };
  const bytes = encodeParquet(nested, [
    { id: 1, event: null },
    { id: 2, event: { status: 'queued', value: 1n } },
    { id: 3, event: { status: 'sent', value: 2n } },
  ]);
  await checkReaders(bytes, nested, {
    where: equal('event.value', 2n), columns: ['event.status'],
  }, [{ event: { status: 'sent' } }]);
  await checkReaders(bytes, nested, {
    columns: ['event.status'], limit: 2,
  }, [{ event: null }, { event: { status: 'queued' } }]);
});

test('stops buffered rows and speculative reads on cancellation', async () => {
  const bytes = encodeParquet(schema, rows, {
    'write.parquet.row-group-size-bytes': '256',
  });
  const where = greaterThanOrEqual('id', 0);
  const controller = new AbortController();
  const stream = decodeParquetFile(range(bytes), schema, {
    where, parquetReadSignal: controller.signal,
  });
  assert.deepEqual((await stream.next()).value, rows[0]);
  controller.abort();
  await assert.rejects(stream.next(), { name: 'AbortError' });

  const second = parquetMetadata(bytes).row_groups[1].columns[0].meta_data;
  let cancelled = false;
  const file = {
    size: bytes.length,
    async read(offset, length, signal) {
      if (offset === Number(second.data_page_offset)) {
        await new Promise(resolve => {
          const timer = setTimeout(resolve, 2000);
          signal.addEventListener('abort', () => {
            clearTimeout(timer);
            cancelled = true;
            resolve();
          }, { once: true });
        });
      }
      return bytes.subarray(offset, offset + length);
    },
  };
  assert.deepEqual(await decodeParquetFileRows(file, schema, {
    where, limit: 1, parquetRowGroupConcurrency: 2,
  }), [rows[0]]);
  assert.equal(cancelled, true);
});
