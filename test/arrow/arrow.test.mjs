import { scanArrow, scanArrowIPC } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RecordBatch, tableFromIPC, TimeUnit } from 'apache-arrow';
import { Field } from 'apache-arrow/schema';
import {
  Dictionary, Int32, List, Map_, Struct, Uint32, Utf8,
} from 'apache-arrow/type';
import { Vector } from 'apache-arrow/vector';
import { IcebergTable } from 'iceberg-typescript';
import { localFileIO } from 'iceberg-typescript/storage';
import { arrowData } from '../../dist/arrow/data.js';
import {
  arrowNestedData, arrowPackedStruct, arrowUtf8List,
} from '../../dist/arrow/nested-data.js';
import {
  packUtf8,
  packUtf8Dictionary,
  validity,
} from '../../dist/rows/packed-utf8.js';
import { field, local } from './arrow-fixture.mjs';

const bytes = (value) => Uint8Array.from(value);

const payload = { metadata: bytes([1, 0, 0]), value: bytes([0]) };

const uuid = '10203040-5060-7080-90a0-b0c0d0e0f000';

const wkb = Buffer.from('0101000000000000000000f03f0000000000000040', 'hex');

const large = 9007199254740993n;

const decimal = '-12345678901234567890123456789.123456789';

const decimalBits = BigInt(decimal.replace('.', ''));

test('projects stored and inherited v3 lineage across Arrow batches',
  async (t) => {
    let table = await local(t, [field(1, 'id', 'int', true)]);
    table = await table.append([{ id: 10 }, { id: 20 }]);
    table = await table.compact({ selection: { rewriteAll: true } });
    const nextRowId = table.metadata['next-row-id'];
    table = await table.append([{ id: 30 }, { id: 40 }]);

    const options = { columns: ['_row_id', 'id'], batchSize: 3, limit: 3 };
    const batches = await Array.fromAsync(scanArrow(table, options));
    assert.deepEqual(batches.map(({ numRows }) => numRows), [3]);
    assert.deepEqual(batches[0].schema.fields.map(({ name }) => name),
      options.columns);
    const rowIds = [...batches[0].getChild('_row_id')];
    const ids = [...batches[0].getChild('id')];
    const expected = [0n, 1n, nextRowId, nextRowId + 1n];
    assert.deepEqual(rowIds, ids.map((id) => expected[id / 10 - 1]));

    const full = await Array.fromAsync(scanArrow(table, {
      columns: options.columns, batchSize: 2,
    }));
    assert.deepEqual(full.flatMap((batch) => [...batch.getChild('_row_id')])
      .sort((a, b) => Number(a - b)), expected);

    const sequences = await Array.fromAsync(table.scanColumns({
      columns: ['_last_updated_sequence_number', 'id'], batchSize: 3,
    }));
    for (const { columns } of sequences) {
      assert.deepEqual(columns._last_updated_sequence_number,
        columns.id.map((id) => id < 30 ? 1n : 3n));
    }
  });

test('inherits exact v3 lineage across the low-word boundary in Arrow',
  async (t) => {
    const empty = await local(t, [field(1, 'id', 'int', true)]);
    const table = await empty.append([{ id: 1 }, { id: 2 }, { id: 3 }]);
    const tasks = await table.planFiles();
    const first = (1n << 56n) + 0xffff_ffffn;
    const sequence = (1n << 54n) + 3n;
    tasks[0].file.firstRowId = first;
    tasks[0].dataSequenceNumber = sequence;

    const [result] = await Array.fromAsync(scanArrow(table, {
      columns: ['_last_updated_sequence_number', '_row_id'], batchSize: 3,
    }, tasks));
    assert.deepEqual([...result.getChildAt(0)], [sequence, sequence, sequence]);
    const rowIds = [first, first + 1n, first + 2n];
    assert.deepEqual([...result.getChildAt(1)], rowIds);
  });

const fields = [
  field(1, 'id', 'long', true),
  field(2, 'amount', 'decimal(38,9)'),
  field(3, 'day', 'date'),
  field(4, 'clock', 'time'),
  field(5, 'instant', 'timestamptz_ns'),
  field(6, 'wall', 'timestamp'),
  field(7, 'uid', 'uuid'),
  field(8, 'fixed', 'fixed[3]'),
  field(9, 'shape', 'geography(OGC:CRS84, KARNEY)'),
  field(10, 'variant', 'variant'),
  field(11, 'unknown', 'unknown'),
  field(12, 'nested', {
    type: 'struct',
    fields: [
      field(13, 'labels', {
        type: 'list',
        'element-id': 14,
        'element-required': false,
        element: 'string',
      }),
      field(15, 'marks', {
        type: 'map',
        'key-id': 16,
        key: 'long',
        'value-id': 17,
        'value-required': false,
        value: 'boolean',
      }),
    ],
  }),
  field(18, 'flag', 'boolean'),
  field(19, 'signed_zero', 'double'),
];

function unscaled(vector) {
  return BigInt.asIntN(
    128,
    vector.data[0].values.reduceRight(
      (value, word) => (value << 32n) | BigInt(word),
      0n,
    ),
  );
}

test(
  'Arrow record batches and IPC retain exact values, logical types, field IDs, and nulls',
  async (t) => {
    let table = await local(t, fields);
    table = await table.append(
      [
        {
          id: large,
          amount: decimal,
          day: '1969-12-31',
          clock: '23:59:59.999999',
          instant: '1969-12-31T23:59:59.999999999Z',
          wall: '1970-01-01T00:00:00.000001',
          uid: uuid,
          fixed: bytes([0, 200, 255]),
          shape: wkb,
          variant: payload,
          nested: {
            labels: ['α', null, ''],
            marks: new Map([
              [large, true],
              [1n, null],
            ]),
          },
          flag: true,
          signed_zero: -0,
        },
        {
          id: large + 1n,
          nested: { labels: [], marks: new Map() },
          flag: false,
        },
        { id: large + 2n },
      ],
      { format: 'parquet' },
    );

    const options = { batchSize: 1, lineage: true };
    const batches = await Array.fromAsync(scanArrow(table, options));
    assert.ok(batches.every((batch) => RecordBatch.isRecordBatch(batch)));
    assert.deepEqual(
      batches.map((batch) => batch.numRows),
      [1, 1, 1],
    );
    const [first, second, third] = batches;
    assert.equal(first.schema.metadata.get('iceberg.schema-id'), '0');
    assert.equal(first.schema.fields[0].metadata.get('PARQUET:field_id'), '1');
    assert.equal(first.schema.fields[0].nullable, false);
    assert.equal(first.getChild('id').get(0), large);
    assert.equal(unscaled(first.getChild('amount')), decimalBits);
    assert.equal(first.getChild('day').data[0].values[0], -1);
    assert.equal(first.getChild('clock').data[0].values[0], 86399999999n);
    assert.equal(first.getChild('instant').type.unit, TimeUnit.NANOSECOND);
    assert.equal(first.getChild('instant').type.timezone, 'UTC');
    assert.equal(first.getChild('instant').data[0].values[0], -1n);
    assert.equal(first.getChild('wall').data[0].values[0], 1n);
    assert.equal(first.getChild('wall').type.timezone, undefined);
    assert.equal(
      Buffer.from(first.getChild('uid').get(0)).toString('hex'),
      uuid.replaceAll('-', ''),
    );
    assert.equal(
      first.schema.fields
        .find((field) => field.name === 'uid')
        .metadata.get('ARROW:extension:name'),
      'arrow.uuid',
    );
    assert.deepEqual(first.getChild('fixed').get(0), bytes([0, 200, 255]));
    const shape = first.schema.fields.find((field) => field.name === 'shape');
    assert.equal(shape.metadata.get('ARROW:extension:name'), 'geoarrow.wkb');
    assert.equal(
      JSON.parse(shape.metadata.get('ARROW:extension:metadata')).edges,
      'karney',
    );
    assert.deepEqual(Buffer.from(first.getChild('shape').get(0)), wkb);
    assert.equal(
      first.schema.fields
        .find((field) => field.name === 'variant')
        .metadata.get('ARROW:extension:name'),
      'arrow.parquet.variant',
    );
    assert.deepEqual(
      first.getChild('variant').getChild('value').get(0),
      payload.value,
    );
    assert.equal(first.getChild('unknown').get(0), null);
    assert.equal(first.getChild('flag').get(0), true);
    assert.equal(second.getChild('flag').get(0), false);
    assert.equal(third.getChild('flag').get(0), null);
    assert.ok(Object.is(first.getChild('signed_zero').get(0), -0));

    const nested = first.getChild('nested');
    const labels = nested.getChild('labels');
    assert.equal(labels.type.valueField.metadata.get('PARQUET:field_id'), '14');
    assert.deepEqual(Array.from(labels.get(0)), ['α', null, '']);
    const marks = nested.getChild('marks');
    const [key, value] = marks.type.children[0].type.children;
    assert.equal(key.metadata.get('PARQUET:field_id'), '16');
    assert.equal(key.nullable, false);
    assert.equal(value.metadata.get('PARQUET:field_id'), '17');
    const entries = marks.data[0].children[0].children;
    assert.deepEqual(Array.from(entries[0].values), [large, 1n]);
    assert.equal(marks.get(0).size, 2);
    assert.equal(second.getChild('nested').getChild('labels').get(0).length, 0);
    assert.equal(third.getChild('nested').get(0), null);
    assert.equal(first.getChild('_row_id').get(0), 0n);
    assert.equal(first.getChild('_last_updated_sequence_number').get(0), 1n);

    const ipc = await tableFromIPC(scanArrowIPC(table, options));
    assert.equal(ipc.numRows, 3);
    assert.deepEqual(Array.from(ipc.getChild('id')), [
      large,
      large + 1n,
      large + 2n,
    ]);
    assert.equal(ipc.getChild('instant').data[0].values[0], -1n);
    assert.equal(unscaled(ipc.getChild('amount').slice(0, 1)), decimalBits);
  },
);

test(
  'Arrow numeric and UTF-8 buffers preserve null bits and multibyte offsets across batches',
  async (t) => {
    let table = await local(
      t,
      [
        field(1, 'id', 'int', true),
        field(2, 'label', 'string'),
        field(3, 'value', 'float'),
      ],
      { 'write.parquet.page-row-limit': '4' },
    );
    const labels = [
      null,
      '',
      'α',
      '🙂',
      '𝄞 café',
      'a\0b',
      null,
      '漢字',
      'z',
      null,
      'e\u0301',
      '',
    ];
    const rows = labels.map((label, i) => ({
      id: i % 2 ? 2147483647 : -2147483648,
      label,
      value: i % 3 ? i + 0.1 : null,
    }));
    table = await table.append(rows);
    const batches = await Array.fromAsync(scanArrow(table, { batchSize: 9 }));
    assert.deepEqual(
      batches.map((batch) => batch.numRows),
      [9, 3],
    );
    assert.deepEqual(
      batches.flatMap((batch) => Array.from(batch.getChild('id'))),
      rows.map((row) => row.id),
    );
    assert.deepEqual(
      batches.flatMap((batch) => Array.from(batch.getChild('label'))),
      labels,
    );
    batches[0].getChild('id').data[0].values[0] = 0;
    const ipc = await tableFromIPC(scanArrowIPC(table, { batchSize: 9 }));
    assert.deepEqual(
      Array.from(ipc.getChild('id')),
      rows.map((row) => row.id),
    );
    assert.deepEqual(Array.from(ipc.getChild('label')), labels);
    assert.deepEqual(
      Array.from(ipc.getChild('value')),
      rows.map((row) => (row.value == null ? null : Math.fround(row.value))),
    );
  },
);

test(
  'Arrow packs plain UTF-8 pages with nullable strings and nullable structs',
  async (t) => {
    const shape = [
      field(1, 'id', 'int', true),
      field(2, 'label', 'string'),
      field(3, 'detail', {
        type: 'struct',
        fields: [field(4, 'label', 'string')],
      }),
    ];
    const labels = [null, '', '花束', '\uFEFFé', '🙂', null, 'Łódź'];
    const rows = labels.map((label, id) => ({
      id,
      label,
      detail: id % 3 === 0 ? null : { label },
    }));
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    const strings = (vector) => {
      const { valueOffsets, values } = vector.data[0];
      return Array.from({ length: vector.length }, (_, index) =>
        vector.isValid(index)
          ? decoder.decode(
              values.subarray(valueOffsets[index], valueOffsets[index + 1]),
            )
          : null,
      );
    };
    for (const version of ['v1', 'v2']) {
      const created = await local(t, shape, {
        'write.parquet.page-version': version,
        'write.parquet.page-row-limit': '3',
        'write.parquet.encoding.column.label': 'plain',
        'write.parquet.encoding.column.detail.label': 'plain',
      });
      const table = await created.append(rows);
      for (let pass = 0; pass < 2; pass++) {
        const batches = await Array.fromAsync(
          scanArrow(table, {
            batchSize: 4,
            arrowStringEncoding: 'utf8',
          }),
        );
        assert.deepEqual(
          batches.flatMap((batch) => strings(batch.getChild('label'))),
          labels,
        );
        assert.deepEqual(
          batches.flatMap((batch) =>
            strings(batch.getChild('detail').getChild('label')),
          ),
          rows.map((row) => row.detail?.label ?? null),
        );
        assert.deepEqual(
          batches.flatMap((batch) =>
            Array.from(batch.getChild('detail'), (value) => value === null),
          ),
          rows.map((row) => row.detail === null),
        );
      }
    }
  },
);

test(
  'nullable struct and nullable child retain independent validity in Arrow',
  async (t) => {
    const fields = [
      field(1, 'id', 'int', true),
      field(2, 'detail', {
        type: 'struct',
        fields: [
          field(3, 'note', 'string'),
          field(4, 'score', 'int', true),
          field(5, 'amount', 'int'),
        ],
      }),
    ];
    const rows = Array.from({ length: 7600 }, (_, id) => ({
      id,
      detail:
        id % 7 === 0
          ? null
          : {
              note: id % 3 === 0 ? null : `tag-${id % 19}`,
              score: id,
              amount: id % 5 === 0 ? null : id * 3,
            },
    }));
    const table = await (
      await local(t, fields, { 'write.parquet.page-row-limit': '1539' })
    ).append(rows);
    for (let i = 0; i < 3; i++) {
      const batches = await Array.fromAsync(
        scanArrow(table, { batchSize: 930 }),
      );
      const actual = batches.flatMap((batch) =>
        Array.from(
          batch.getChild('detail'),
          (value) =>
            value && {
              note: value.note,
              score: value.score,
              amount: value.amount,
            },
        ),
      );
      assert.deepEqual(
        actual,
        rows.map((row) => row.detail),
      );
    }
    const partial = await Array.fromAsync(
      scanArrow(table, { columns: ['detail.note'] }),
    );
    assert.deepEqual(
      partial.flatMap((batch) =>
        Array.from(batch.getChild('detail'), (detail) => detail && detail.note),
      ),
      rows.map(({ detail }) => detail?.note ?? null),
    );
  },
);

test(
  'Arrow IPC yields before later data files are read and closes the scan on return',
  async (t) => {
    let table = await local(t, [field(1, 'id', 'long', true)]);
    table = await table.append([{ id: 1n }], { format: 'parquet' });
    table = await table.append([{ id: 2n }], { format: 'parquet' });
    const reads = new Set();
    const observed = await IcebergTable.fromMetadata(table.metadataLocation, {
      read(path, signal) {
        if (path.endsWith('.parquet')) {
          reads.add(path);
        }
        return localFileIO.read(path, signal);
      },
    });
    const stream = scanArrowIPC(observed, { batchSize: 1 });
    assert.equal((await stream.next()).done, false);
    assert.equal(reads.size, 1);
    assert.equal((await stream.return()).done, true);
    assert.equal(reads.size, 1);
  },
);

test('Arrow nested readers combine packed and decoded lists and structs', () => {
  const listField = new Field(
    'tags',
    new List(new Field('element', new Utf8(), true)),
    true,
  );
  const packed = {
    length: 2,
    elementId: 14,
    valueOffsets: new Int32Array([0, 1, 1]),
    nullCount: 1,
    nullBitmap: Uint8Array.of(1),
    elements: packUtf8(['x'], 'tags'),
  };
  const lists = arrowUtf8List(
    listField,
    [
      { length: 2, lists: [{ packed, start: 0, end: 2 }] },
      [['z']],
    ],
    3,
  );
  const listVector = new Vector([lists]);
  const listValues = Array.from(listVector, (value) =>
    value === null ? null : Array.from(value),
  );
  assert.deepEqual(
    listValues,
    [['x'], null, ['z']],
  );
  assert.deepEqual(Array.from(lists.valueOffsets), [0, 1, 1, 2]);

  const recordField = new Field(
    'record',
    new Struct([
      new Field('name', new Utf8(), true),
      new Field('id', new Int32(), true),
    ]),
    true,
  );
  const decoded = arrowPackedStruct(
    recordField,
    [[{ name: 'a', id: 1 }, null, { name: 'b', id: 2 }]],
    3,
    arrowData,
  );
  assert.deepEqual(
    Array.from(new Vector([decoded]), (value) => value?.name ?? null),
    ['a', null, 'b'],
  );
  const packedNames = packUtf8(['left', 'right'], 'name');
  const packedStruct = arrowPackedStruct(
    recordField,
    [{
      length: 2,
      struct: [
        {
          length: 2,
          spans: [{ packed: packedNames, start: 0, end: 2 }],
        },
        new Int32Array([10, 20]),
      ],
      nullCount: 1,
      nullBitmap: Uint8Array.of(1),
    }],
    2,
    arrowData,
  );
  assert.deepEqual(
    Array.from(new Vector([packedStruct]), (value) => value?.name ?? null),
    ['left', null],
  );
  assert.throws(
    () => arrowPackedStruct(
      recordField,
      [{ length: 1, struct: [], nullCount: 0 }],
      1,
      arrowData,
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => arrowPackedStruct(
      recordField,
      [new Int32Array([1])],
      1,
      arrowData,
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('Arrow dictionary conversion keeps full pages and reduces dense and sparse slices', () => {
  const field = new Field(
    'label',
    new Dictionary(new Utf8(), new Uint32(), 0, false),
    true,
  );
  const labels = Array.from({ length: 4_096 }, (_, row) =>
    row % 19 === 0
      ? null
      : ['red', 'blue', 'green', 'amber', 'violet'][row % 5],
  );
  const entries = ['red', 'blue', 'green', 'amber', 'violet'];
  const entryIds = new Map(entries.map((value, index) => [value, index]));
  const definitions = Uint8Array.from(
    labels,
    (value) => value === null ? 0 : 1,
  );
  const indexes = Uint8Array.from(
    labels.filter((value) => value !== null)
      .map((value) => entryIds.get(value)),
  );
  const packed = packUtf8Dictionary(
    packUtf8(entries, 'label'),
    indexes,
    labels.length,
    definitions,
    Infinity,
    'Parquet',
  );
  assert.ok(packed);

  const full = arrowData(field, {
    length: labels.length,
    spans: [{ packed, start: 0, end: labels.length }],
  });
  assert.deepEqual(Array.from(new Vector([full])), labels);
  const dense = arrowData(field, {
    length: 200,
    spans: [{ packed, start: 100, end: 300 }],
  });
  assert.deepEqual(Array.from(new Vector([dense])), labels.slice(100, 300));

  const wideEntries = Array.from({ length: 256 }, (_, index) =>
    `entry-${index}`,
  );
  const wideLabels = Array.from({ length: 4_096 }, (_, row) =>
    wideEntries[row % 32],
  );
  const wide = packUtf8Dictionary(
    packUtf8(wideEntries, 'label'),
    Uint8Array.from(wideLabels, (_, row) => row % 32),
    wideLabels.length,
    undefined,
    Infinity,
    'Parquet',
  );
  assert.ok(wide);
  const sparse = arrowData(field, {
    length: 64,
    spans: [{ packed: wide, start: 100, end: 164 }],
  });
  assert.deepEqual(
    Array.from(new Vector([sparse])),
    wideLabels.slice(100, 164),
  );
});

test('Arrow nested decoded values retain list, map, and struct shapes', () => {
  const read = (field, values, signal) => arrowData(field, values, signal);
  const structField = new Field(
    'person',
    new Struct([
      new Field('name', new Utf8(), true),
      new Field('age', new Int32(), true),
    ]),
    true,
  );
  const people = [
    { name: 'User01', age: 37 }, null, { name: 'User17', age: 42 },
  ];
  const peopleData = arrowNestedData(
    structField,
    people,
    validity(people),
    read,
  );
  const peopleVector = new Vector([peopleData]);
  assert.equal(peopleVector.get(0).name, 'User01');
  assert.equal(peopleVector.get(1), null);
  assert.equal(peopleVector.get(2).age, 42);

  const listField = new Field(
    'tags',
    new List(new Field('element', new Utf8(), true)),
    true,
  );
  const tags = [['α', 'β'], null, []];
  const tagsData = arrowNestedData(listField, tags, validity(tags), read);
  assert.deepEqual(
    Array.from(new Vector([tagsData]), (value) =>
      value === null ? null : Array.from(value),
    ),
    [['α', 'β'], null, []],
  );

  const mapField = new Field(
    'labels',
    new Map_(new Field(
      'entries',
      new Struct([
        new Field('key', new Utf8(), false),
        new Field('value', new Int32(), true),
      ]),
      false,
    )),
    true,
  );
  const labels = [new Map([['x', 1], ['y', 2]]), null, new Map()];
  const labelsData = arrowNestedData(
    mapField,
    labels,
    validity(labels),
    read,
  );
  assert.deepEqual(
    Array.from(new Vector([labelsData]), (value) =>
      value === null ? null : [...value],
    ),
    [[['x', 1], ['y', 2]], null, []],
  );
  assert.equal(
    arrowNestedData(
      new Field('number', new Int32(), true),
      [1],
      validity([1]),
      read,
    ),
    undefined,
  );
  assert.throws(
    () => arrowNestedData(listField, [{ bad: true }], validity([{}]), read),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => arrowNestedData(mapField, [42], validity([42]), read),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => arrowUtf8List(structField, [], 0),
    { icebergCode: 'CORRUPT_DATA' },
  );
});
