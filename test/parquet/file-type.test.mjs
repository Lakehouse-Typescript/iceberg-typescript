import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeParquet, decodeParquetFile } from '../../dist/parquet/index.js';
import { readCompactStruct } from '../../dist/parquet/thrift.js';
import { encodeParquet } from '../../dist/parquet/write/index.js';
import {
  parquetFixture,
  parquetMetadata,
  parquetV1Page,
} from './parquet-fixtures.mjs';

const field = (id, name, type) => ({ id, name, type, required: false });
const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const payloadFields = [
  'uri',
  'offset',
  'size',
  'content_type',
  'checksum',
  'inline',
];

function value(properties) {
  return {
    uri: null,
    offset: null,
    size: null,
    content_type: null,
    checksum: null,
    inline: null,
    ...properties,
  };
}

test(
  'writes and reads Parquet FILE groups in rows, structs, lists and map values',
  async () => {
    const definition = schema([
      field(1, 'asset', 'file'),
      field(10, 'group', {
        type: 'struct',
        fields: [field(11, 'doc', 'file')],
      }),
      field(20, 'samples', {
        type: 'list',
        'element-id': 21,
        'element-required': false,
        element: 'file',
      }),
      field(30, 'attachments', {
        type: 'map',
        'key-id': 31,
        key: 'string',
        'value-id': 32,
        'value-required': false,
        value: 'file',
      }),
    ]);
    const inline = {
      inline: Uint8Array.of(0, 255),
      content_type: 'image/jpeg',
      checksum: 'ETAG:fixture',
    };
    const locator = {
      uri: 'objects/segment.bin',
      offset: 9007199254740993n,
      size: 11n,
    };
    const empty = { inline: new Uint8Array() };
    const rows = [
      {
        asset: locator,
        group: { doc: inline },
        samples: [null, empty],
        attachments: new Map([
          ['copy', locator],
          ['unset', null],
        ]),
      },
      { asset: null, group: null, samples: [], attachments: new Map() },
    ];
    const bytes = encodeParquet(definition, rows);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const footerLength = view.getUint32(bytes.length - 8, true);
    const footer = readCompactStruct({
      view,
      offset: bytes.length - 8 - footerLength,
    });
    for (const id of [1, 11, 21, 32]) {
      const group = footer.field_2.find((item) => item.field_9 === id);
      assert.deepEqual(group.field_10, { field_19: {} });
      assert.equal(group.field_6, undefined);
    }
    const { schema: physical } = parquetMetadata(bytes);
    const groups = physical.flatMap((item, index) =>
      item.logical_type?.type === 'FILE'
        ? [
            {
              id: item.field_id,
              children: physical.slice(index + 1, index + 7),
            },
          ]
        : [],
    );
    assert.deepEqual(
      groups.map((group) => group.id),
      [1, 11, 21, 32],
    );
    for (const { id, children } of groups) {
      assert.deepEqual(
        children.map((child) => child.name),
        payloadFields,
      );
      assert.deepEqual(
        children.map((child) => child.field_id),
        payloadFields.map((_, index) => id + index + 1),
      );
      assert.ok(
        children.every((child) => child.repetition_type === 'OPTIONAL'),
      );
    }
    const expected = [
      {
        asset: value(locator),
        group: { doc: value(inline) },
        samples: [null, value(empty)],
        attachments: new Map([
          ['copy', value(locator)],
          ['unset', null],
        ]),
      },
      rows[1],
    ];
    assert.deepEqual(await decodeParquet(bytes, definition), expected);
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return Buffer.from(bytes.subarray(offset, offset + length));
      },
    };
    const resolved = value({
      ...locator,
      uri: 's3://bucket/table/objects/segment.bin',
    });
    assert.deepEqual(
      await Array.fromAsync(
        decodeParquetFile(source, definition, {
          tableLocation: 's3://bucket/table',
        }),
      ),
      [
        {
          ...expected[0],
          asset: resolved,
          attachments: new Map([
            ['copy', resolved],
            ['unset', null],
          ]),
        },
        expected[1],
      ],
    );
  },
);

test('reads sparse Parquet FILE groups by Iceberg sub-field ID', async () => {
  const parameters = ({
    id = 7,
    name = 'inline',
    required = false,
    logical = { field_19: {} },
  } = {}) =>
    parquetFixture(
      [
        {
          field_3: 1,
          field_4: 'asset',
          field_5: 1,
          field_9: 1,
          ...(logical && { field_10: logical }),
        },
        { field_1: 6, field_3: required ? 0 : 1, field_4: name, field_9: id },
      ],
      [
        {
          path: ['asset', name],
          type: 6,
          pages: [
            parquetV1Page(Buffer.of(3, 0, 0, 0, 3, 8, 0, 1, 0, 0, 0, 0x42), 2),
          ],
        },
      ],
      2,
    );
  const definition = schema([field(1, 'asset', 'file')]);
  const bytes = parameters();
  assert.deepEqual(await decodeParquet(bytes, definition), [
    { asset: null },
    { asset: value({ inline: Uint8Array.of(0x42) }) },
  ]);
  await assert.rejects(
    decodeParquet(parameters({ id: 8 }), definition),
    /Invalid Parquet FILE sub-field/,
  );
  await assert.rejects(
    decodeParquet(parameters({ name: 'bytes' }), definition),
    /Invalid Parquet FILE sub-field/,
  );
  await assert.rejects(
    decodeParquet(parameters({ required: true }), definition),
    /Invalid Parquet FILE sub-field/,
  );
  for (const logical of [{ field_19: 1 }, { field_3: {}, field_19: {} }]) {
    await assert.rejects(decodeParquet(parameters({ logical }), definition), {
      icebergCode: 'CORRUPT_DATA',
      message: 'Invalid Parquet FILE annotation',
    });
  }
  await assert.rejects(
    decodeParquet(parameters({ logical: false }), definition),
    {
      icebergCode: 'INVALID_ARGUMENT',
      message: 'Parquet column "asset" (field 1) is struct' +
        ' and cannot be read as file',
    },
  );
  const plain = schema([
    field(1, 'asset', {
      type: 'struct',
      fields: [field(7, 'inline', 'binary')],
    }),
  ]);
  await assert.rejects(
    decodeParquet(bytes, plain),
    {
      icebergCode: 'INVALID_ARGUMENT',
      message: 'Parquet column "asset" (field 1) is file' +
        ' and cannot be read as struct',
    },
  );
});
