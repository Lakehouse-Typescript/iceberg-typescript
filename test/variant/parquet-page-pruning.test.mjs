import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import { parquetSchema } from '../../dist/parquet/schema.js';
import { encodeParquet } from '../../dist/entrypoints/parquet.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { parseParquetFooter } from '../../dist/parquet/read/file/footer.js';
import {
  parquetVariantField,
  parquetVariantGroupRanges,
} from '../../dist/parquet/read/projection/variant-pruning.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import {
  compare,
  extract,
  long,
  observeReads,
  properties,
  scalar,
  schema,
} from './parquet-pruning-fixture.mjs';

const pageProperties = {
  ...properties,
  'write.parquet.page-size-bytes': '16',
  'write.parquet.row-group-size-bytes': '4000000',
  'write.parquet.page-row-limit': '32',
  'write.metadata.metrics.default': 'counts',
};

const pageRows = Array.from({ length: 256 }, (_, index) => ({
  id: BigInt(index),
  padding: String(index).padStart(4096, 'a'),
  payload: scalar(
    (() => {
      if (index === 233) {
        return Uint8Array.of(20, 147, 0, 0, 0);
      }
      if (index >= 30 && index % 2 === 0) {
        return Uint8Array.of(0);
      }
      return long(index);
    })(),
  ),
}));

test(
  'native plaintext and encrypted Variant page scans preserve fallback matches and physical row IDs',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-native-variant-pages-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    for (const key of [undefined, encryption]) {
      let table = await LocalTable.create(
        join(root, key ? 'encrypted' : 'plaintext'),
        schema,
        {
          formatVersion: 3,
          properties: {
            ...pageProperties,
            ...(key && {
              'encryption.key-id': fixtureMasterKeyId,
              'write.parquet.page-version': 'v1',
            }),
          },
        },
      );
      table = await table.append(pageRows, { encryption: key });
      const { opened, file, metadata, reads } = await observeReads(table, key);
      assert.equal(metadata.row_groups.length, 1);
      const [label, typed, fallback] = ['metadata', 'typed_value', 'value'].map(
        (name) =>
          metadata.row_groups[0].columns.find(
            ({ meta_data: columnMetadata }) =>
              columnMetadata.path_in_schema.join('.') === `payload.${name}`,
          ),
      );
      assert.equal(label.column_index_length, undefined);
      assert.ok(
        typed.column_index_length > 0 && fallback.column_index_length > 0,
      );
      const where = compare('eq', extract(), 147n);
      const options = {
        where,
        columns: ['id', 'padding'],
        lineage: true,
        encryption: key,
      };
      const expected = [147, 233].map((index) => ({
        id: BigInt(index),
        padding: pageRows[index].padding,
        _row_id: BigInt(index),
        _last_updated_sequence_number: 1n,
      }));
      assert.deepEqual(await Array.fromAsync(opened.scan(options)), expected);
      const bytes = reads.reduce((sum, [start, end]) => sum + end - start, 0n);
      assert.ok(
        bytes < file.fileSize / 2n,
        `read ${bytes} of ${file.fileSize} bytes (encrypted ${!!key})`,
      );
      reads.length = 0;
      const columns = { ...options, lineage: false, batchSize: 1 };
      const batches = await Array.fromAsync(opened.scanColumns(columns));
      assert.deepEqual(
        batches,
        expected.map(({ id, padding }) => ({
          rowCount: 1,
          columns: { id: [id], padding: [padding] },
        })),
      );
      assert.ok(
        reads.reduce((sum, [start, end]) => sum + end - start, 0n) <
          file.fileSize / 2n,
      );
      const isNull = { op: 'is-null', child: extract() };
      assert.deepEqual(
        await Array.fromAsync(
          opened.scan({
            ...options,
            columns: ['id'],
            lineage: false,
            where: {
              op: 'and',
              predicates: [isNull, { op: 'gte', column: 'id', value: 250n }],
            },
          }),
        ),
        [{ id: 250n }, { id: 252n }, { id: 254n }],
      );
      table = await table.deletePositions(
        [{ path: file.path, position: 147n }],
        {
          encryption: key,
        },
      );
      assert.deepEqual(
        await Array.fromAsync(table.scan(options)),
        expected.slice(1),
      );
      assert.deepEqual(
        await Array.fromAsync(table.scanColumns(columns)),
        batches.slice(1),
      );
    }
  },
);

test(
  'Variant leaf indexes respect Parquet index and column statistics settings',
  () => {
    for (const [key, setting] of [
      ['write.parquet.page-index-enabled', 'false'],
      ['write.parquet.stats-enabled.column.payload', 'false'],
    ]) {
      const bytes = encodeParquet(schema, pageRows, {
        ...pageProperties,
        [key]: setting,
      });
      const { columns } = parquetMetadata(bytes).row_groups[0];
      for (const name of ['value', 'typed_value']) {
        const leaf = columns.find(
          ({ meta_data: columnMetadata }) =>
            columnMetadata.path_in_schema.join('.') === `payload.${name}`,
        );
        assert.ok(leaf.offset_index_length > 0);
        assert.equal(leaf.column_index_length, undefined);
      }
    }
  },
);

test(
  'Variant group statistics preserve floating zero, count nulls and NaNs, and keep incomplete fallbacks',
  () => {
    const float = Buffer.alloc(9);
    float[0] = 28;
    const bytes = encodeParquet(
      schema,
      [{ id: 1n, payload: scalar(float), padding: 'a' }],
      properties,
    );
    const footerLength = Buffer.from(bytes).readUInt32LE(bytes.length - 8);
    const { statistics: wire } = parseParquetFooter(
      bytes.subarray(bytes.length - 8 - footerLength, bytes.length - 8),
    );
    const metadata = parquetMetadata(bytes);
    const [group] = metadata.row_groups;
    const field = parquetVariantField(
      parquetSchema(metadata).children[1],
      { id: 2, members: [], path: '$' },
      () => true,
    );
    assert.ok(field);
    const index = (path) =>
      group.columns.findIndex(
        (column) => column.meta_data.path_in_schema.at(-1) === path,
      );
    const typed = index('typed_value');
    const raw = index('value');
    const testPredicate = (predicate, stats) =>
      bindPredicate(schema, predicate).mightMatch({
        recordCount: 1n,
        lowerBounds: null,
        upperBounds: null,
        nullCounts: null,
        nanCounts: null,
        valueCounts: null,
        variantFieldRange: parquetVariantGroupRanges([field], group, stats, 1n),
      });
    const operand = extract([], 'double');
    const stats = [...wire.groups[0]];
    stats[typed] = { ...stats[typed], nanCount: 0n };
    assert.equal(testPredicate(compare('eq', operand, -0), stats), true);
    assert.equal(testPredicate(compare('eq', operand, 0), stats), true);
    assert.equal(testPredicate(compare('eq', operand, 1.5), stats), false);
    assert.equal(testPredicate({ op: 'is-nan', child: operand }, stats), false);
    assert.equal(
      testPredicate({ op: 'is-null', child: operand }, stats),
      false,
    );
    assert.equal(
      testPredicate(
        { op: 'not-null', child: operand },
        stats.map((item, i) => (i === typed ? { nullCount: 1n } : item)),
      ),
      false,
    );
    assert.equal(
      testPredicate(
        compare('eq', operand, 1.5),
        stats.map((item, i) => (i === raw ? undefined : item)),
      ),
      true,
    );
  },
);
