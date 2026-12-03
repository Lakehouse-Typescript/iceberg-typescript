import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  createMetadata,
  parseIcebergJson,
  parseMetadata,
  schemaFor,
  stringifyIcebergJson,
} from '../../dist/entrypoints/metadata.js';
import {
  jsonDefault,
  missingValue,
  valueForWrite,
} from '../../dist/metadata/schema/field-values.js';
import { wireMetadata } from '../../dist/metadata/schema/schema-json.js';
import { scanPartitionReader } from '../../dist/catalog/rest/scan/partition.js';
import {
  widenRetainedFloatDefaults,
} from '../../dist/schema-update/defaults.js';

const floatBoundary =
  (1n << 54n) + (1n << 30n) + 1n;
const floatRounded = Number((1n << 54n) + (1n << 31n));
const doubleInteger = 9007199254740993n;
const doubleRounded = 9007199254740992;

const schema = (defaults = false) => ({
  type: 'struct',
  'schema-id': 0,
  fields: [
    {
      id: 1,
      name: 'ratio',
      type: 'float',
      required: false,
      ...(defaults && { 'initial-default': 0, 'write-default': 0 }),
    },
    {
      id: 2,
      name: 'amount',
      type: 'double',
      required: false,
      ...(defaults && { 'initial-default': 1, 'write-default': 1 }),
    },
  ],
});

test('accepts whole-number tokens for float and double schema defaults', () => {
  const metadata = createMetadata(
    'file:///table', schema(true), { formatVersion: 3 },
  );
  const wholeNumberJson = stringifyIcebergJson(metadata);
  assert.match(wholeNumberJson, /"initial-default":0,/);
  assert.match(wholeNumberJson, /"write-default":0(?:,|})/);
  assert.doesNotThrow(() => parseMetadata(wholeNumberJson));

  const raw = structuredClone(metadata);
  const rawFields = schemaFor(raw).fields;
  rawFields[0]['initial-default'] = floatBoundary;
  rawFields[0]['write-default'] = floatBoundary;
  rawFields[1]['initial-default'] = doubleInteger;
  rawFields[1]['write-default'] = doubleInteger;
  const parsed = parseMetadata(stringifyIcebergJson(raw));
  const [ratio, amount] = schemaFor(parsed).fields;

  assert.equal(
    jsonDefault('float', ratio['initial-default']),
    floatRounded,
  );
  assert.equal(
    jsonDefault('double', amount['initial-default']),
    doubleRounded,
  );
  assert.equal(
    missingValue(ratio, { identity: new Map() }), floatRounded,
  );
  assert.equal(
    missingValue(amount, { identity: new Map() }), doubleRounded,
  );
  assert.equal(valueForWrite({}, [ratio]), floatRounded);
  assert.equal(valueForWrite({}, [amount]), doubleRounded);

  const rewritten = stringifyIcebergJson(wireMetadata(parsed));
  assert.ok(rewritten.includes(`"initial-default":${floatRounded}.0`));
  assert.ok(rewritten.includes(`"initial-default":${doubleRounded}.0`));
  assert.doesNotThrow(() => parseMetadata(rewritten));
});

test('reads whole-number tokens in REST float and double partitions', () => {
  const partitioned = createMetadata(
    'file:///partitioned',
    schema(),
    {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 1, 'field-id': 1000,
            name: 'ratio', transform: 'identity',
          },
          {
            'source-id': 2, 'field-id': 1001,
            name: 'amount', transform: 'identity',
          },
        ],
      },
    },
  );
  const wire = parseIcebergJson(
    '{"spec-id":0,"partition":{"1000":18014399583223809,' +
      '"1001":9007199254740993}}',
  );
  const result = scanPartitionReader(partitioned)(wire);

  assert.deepEqual(result.partition, {
    ratio: floatRounded,
    amount: doubleRounded,
  });
});

test('widens parsed whole-number float defaults using float rounding', () => {
  const before = {
    type: 'struct',
    'schema-id': 0,
    fields: [{
      id: 1,
      name: 'ratio',
      type: 'float',
      required: false,
      'initial-default': floatBoundary,
    }],
  };
  const after = {
    type: 'struct',
    'schema-id': 1,
    fields: [{
      id: 1,
      name: 'ratio',
      type: 'double',
      required: false,
      'initial-default': floatBoundary,
    }],
  };

  widenRetainedFloatDefaults(before, after);

  assert.equal(after.fields[0]['initial-default'], floatRounded);
});
