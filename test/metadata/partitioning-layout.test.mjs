import assert from 'node:assert/strict';
import test from 'node:test';
import {
  canWriteSortOrder,
  checkPartitionSpecs,
  checkSortOrders,
  isUnpartitioned,
  javaV4PreviewManifestLayout,
  legacyPartitionFieldsKey,
  legacySortOrders,
  partitionSpecKey,
  partitionSpecsById,
  partitionTransformKey,
  requiresJavaCompatibleTruncate,
  singleTransformSource,
  sortOrderKey,
  specsFor,
  transformSourceIds,
  usesJavaV4Preview,
  usesV4RootManifests,
  validatePartitionNames,
  validatePartitionWrite,
  validateSortOrderWrite,
  validateV4LayoutChange,
  v4ManifestLayoutProperty,
} from '../../dist/metadata/partitioning/layout.js';

const field = (source, name = 'p', transform = 'identity') => ({
  'source-id': source,
  'field-id': 1000,
  name,
  transform,
});
const spec = (...fields) => ({ 'spec-id': 0, fields });
const sortField = (source, transform = 'identity') => ({
  'source-id': source,
  transform,
  direction: 'asc',
  'null-order': 'nulls-first',
});
const schema = (...fields) => ({ type: 'struct', 'schema-id': 0, fields });
const scalar = (id, name, type) => ({ id, name, type, required: false });

test('selects the v4 manifest and truncate compatibility modes', () => {
  const native = { 'format-version': 4, properties: {} };
  const preview = {
    'format-version': 4,
    properties: { [v4ManifestLayoutProperty]: javaV4PreviewManifestLayout },
  };

  assert.equal(usesV4RootManifests(native), true);
  assert.equal(usesV4RootManifests(preview), false);
  assert.equal(usesV4RootManifests({ 'format-version': 3 }), false);
  assert.equal(usesJavaV4Preview(preview), true);
  assert.equal(usesJavaV4Preview(native), false);
  assert.equal(usesJavaV4Preview({ 'format-version': 3 }), false);
  assert.equal(requiresJavaCompatibleTruncate(preview), false);
  assert.equal(requiresJavaCompatibleTruncate(native), false);
  assert.equal(requiresJavaCompatibleTruncate({ 'format-version': 1 }), false);
  assert.equal(requiresJavaCompatibleTruncate({ 'format-version': 2 }), false);
  assert.equal(requiresJavaCompatibleTruncate({
    'format-version': 2,
    properties: { 'write.partition.truncate-mode': 'java-compatible' },
  }), true);
  assert.equal(requiresJavaCompatibleTruncate({
    'format-version': 2,
    properties: { 'write.partition.truncate-mode': 'spec' },
  }), false);
});

test('validates v4 manifest layout transitions', () => {
  const table = {
    'format-version': 4,
    snapshots: [],
    properties: { [v4ManifestLayoutProperty]: 'draft' },
  };
  assert.doesNotThrow(() => validateV4LayoutChange(table, 'draft'));
  assert.doesNotThrow(() => validateV4LayoutChange({
    ...table,
    'format-version': 3,
  }, 'invalid'));
  assert.throws(() => validateV4LayoutChange(table, 'invalid'),
    /Invalid write\.v4\.manifest-layout/);
  assert.throws(() => validateV4LayoutChange({
    ...table,
    snapshots: [{ 'root-manifest': 'root.avro' }],
  }, javaV4PreviewManifestLayout), /cannot retain native v4 root manifests/);
  assert.doesNotThrow(() => validateV4LayoutChange(table,
    javaV4PreviewManifestLayout));
  assert.throws(() => validateV4LayoutChange({
    ...table,
    properties: {
      [v4ManifestLayoutProperty]: javaV4PreviewManifestLayout,
    },
    snapshots: [{ 'manifest-list': 'list.avro' }],
  }, 'draft'), /Keep the Java preview layout/);
  assert.throws(() => validateV4LayoutChange({
    ...table,
    properties: {
      [v4ManifestLayoutProperty]: javaV4PreviewManifestLayout,
    },
  }, 'draft', true), /Keep the Java preview layout/);
  assert.doesNotThrow(() => validateV4LayoutChange(table, 'draft', false));
  assert.doesNotThrow(() => validateV4LayoutChange({
    ...table,
    properties: {
      [v4ManifestLayoutProperty]: javaV4PreviewManifestLayout,
    },
    snapshots: [],
  }, 'draft'));
});

test('normalizes transform and spec keys and legacy sort orders', () => {
  const multi = { 'source-ids': [3, 4], transform: 'custom', name: 'x' };
  assert.deepEqual(transformSourceIds(field(2)), [2]);
  assert.deepEqual(transformSourceIds(multi), [3, 4]);
  assert.equal(singleTransformSource(field(2)), 2);
  assert.throws(() => singleTransformSource({ transform: 'bucket[8]' }),
    /multiple source columns/);
  assert.throws(() => singleTransformSource({
    'source-ids': [1, 2], transform: 'custom',
  }), /multiple source columns/);
  assert.equal(partitionTransformKey('bucket[08]'), 'bucket[8]');
  assert.equal(partitionTransformKey('identity'), 'identity');
  assert.equal(partitionSpecKey([field(2, 'p', 'bucket[08]')]),
    partitionSpecKey([field(2, 'p', 'bucket[8]')]));
  assert.equal(sortOrderKey([sortField(2, 'truncate[04]')]),
    sortOrderKey([sortField(2, 'truncate[4]')]));
  assert.equal(legacyPartitionFieldsKey([
    { 'source-id': 2, name: 'p', transform: 'bucket[08]' },
  ]), JSON.stringify([['p', 2, 1000, 'bucket[8]']]));

  assert.deepEqual(legacySortOrders({}), {
    'default-sort-order-id': 0,
    'sort-orders': [{ 'order-id': 0, fields: [] }],
  });
  assert.deepEqual(legacySortOrders({
    'sort-orders': [{ 'order-id': 5, fields: [] }],
  }), {
    'default-sort-order-id': 5,
    'sort-orders': [{ 'order-id': 5, fields: [] }],
  });
  assert.deepEqual(legacySortOrders({
    'sort-orders': [
      { 'order-id': 5, fields: [] },
      { 'order-id': 8, fields: [] },
    ],
  }), {
    'default-sort-order-id': 0,
    'sort-orders': [
      { 'order-id': 5, fields: [] },
      { 'order-id': 8, fields: [] },
      { 'order-id': 0, fields: [] },
    ],
  });
  assert.deepEqual(legacySortOrders({
    'default-sort-order-id': 0,
    'sort-orders': [{ 'order-id': 0, fields: [] }],
  }), {
    'default-sort-order-id': 0,
    'sort-orders': [{ 'order-id': 0, fields: [] }],
  });
});

test('reads current and legacy partition spec layouts', () => {
  const current = { 'partition-specs': [spec(field(2))] };
  assert.equal(specsFor(current), current['partition-specs']);
  assert.deepEqual(specsFor({
    'default-spec-id': 7,
    'partition-spec': [{ 'source-id': 2, name: 'p', transform: 'identity' }],
  }), [{
    'spec-id': 7,
    fields: [{ ...field(2), name: 'p' }],
  }]);
  assert.deepEqual(specsFor({}), [{ 'spec-id': 0, fields: [] }]);
  assert.deepEqual(specsFor({ 'partition-spec': [{
    'source-id': 2, 'field-id': 1001, name: 'p', transform: 'identity',
  }] }), [{
    'spec-id': 0,
    fields: [{
      'source-id': 2, 'field-id': 1001, name: 'p', transform: 'identity',
    }],
  }]);
  assert.deepEqual([...partitionSpecsById({ 'partition-specs': [
    spec(field(2)), { 'spec-id': 4, fields: [] },
  ] }).keys()], [0, 4]);
  assert.equal(isUnpartitioned(spec()), true);
  assert.equal(isUnpartitioned(spec(field(1, 'p', 'void'))), true);
  assert.equal(isUnpartitioned(spec(field(1))), false);
});

test('validates partition spec source IDs, recovery, and defaults', () => {
  const legacy = {
    'partition-spec': [{
      'source-id': 1, name: 'p', transform: 'identity',
    }],
  };
  assert.doesNotThrow(() => checkPartitionSpecs(legacy, 1));
  assert.throws(() => checkPartitionSpecs({}, 1), /Missing partition spec/);

  const recover = {
    'partition-spec': [{
      'source-id': 1, name: 'p', transform: 'identity',
    }],
    'partition-specs': [{
      'spec-id': 4,
      fields: [{
        'source-id': 1, 'field-id': 1000, name: 'p', transform: 'identity',
      }],
    }],
  };
  checkPartitionSpecs(recover, 1);
  assert.equal(recover['default-spec-id'], 4);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [
      { 'spec-id': 2, fields: [] },
      { 'spec-id': 3, fields: [] },
    ],
  }, 1), /Missing default partition spec/);

  const missingSources = () => checkPartitionSpecs({
    'partition-specs': [{
      'spec-id': 0,
      fields: [{ name: 'p', transform: 'identity' }],
    }],
    'default-spec-id': 0,
  }, 2);
  assert.throws(missingSources, /Invalid partition or sort source IDs/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [{
      ...field(1), 'source-ids': [1, 2],
    }] }],
    'default-spec-id': 0,
  }, 3), /Invalid partition or sort source IDs/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [{
      'source-ids': [1], name: 'p', transform: 'custom',
    }] }],
    'default-spec-id': 0,
  }, 3), /at least two source IDs/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [{
      'source-ids': [1, 2], name: 'p', transform: 'identity',
    }] }],
    'default-spec-id': 0,
  }, 3), /accepts one source ID/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [{
      'source-id': 0, name: 'p', transform: 'custom',
    }] }],
    'default-spec-id': 0,
  }, 2), /Invalid transform source ID/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [{
      'source-id': 1, name: '', transform: 'custom',
    }] }],
    'default-spec-id': 0,
  }, 2), /Invalid or duplicate partition field name/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [{
      'source-id': 1, name: 'p', transform: '',
    }] }],
    'default-spec-id': 0,
  }, 2), /Missing partition or sort transform/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{
      'spec-id': 0,
      fields: [field(1), field(2, 'q')],
    }],
    'default-spec-id': 0,
  }, 2), /Duplicate partition field ID/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [field(1)] }],
    'default-spec-id': 0,
    'last-partition-id': 999,
  }, 2), /exceeds last-partition-id/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [
      { 'spec-id': 0, fields: [] },
      { 'spec-id': 0, fields: [] },
    ],
    'default-spec-id': 0,
  }, 2), /Duplicate partition spec ID/);
  assert.throws(() => checkPartitionSpecs({
    'partition-specs': [{ 'spec-id': 0, fields: [] }],
    'default-spec-id': '0',
  }, 2), /Missing default partition spec/);
  assert.throws(() => checkPartitionSpecs({
    'partition-spec': [
      { 'source-id': 1, name: 'p', transform: 'identity' },
      { 'source-id': 2, 'field-id': 1001, name: 'q', transform: 'identity' },
    ],
  }, 1), /only some field IDs/);
  const recoveredFields = {
    'partition-specs': [{ 'spec-id': 0, fields: [{
      'source-id': 1, name: 'p', transform: 'identity',
    }] }],
    'default-spec-id': 0,
  };
  checkPartitionSpecs(recoveredFields, 1);
  assert.equal(
    recoveredFields['partition-specs'][0].fields[0]['field-id'],
    1000,
  );
});

test('validates sort order IDs and transform fields', () => {
  const inferred = {
    'sort-orders': [{ 'order-id': 3, fields: [sortField(2)] }],
  };
  checkSortOrders(inferred, 1);
  assert.equal(inferred['default-sort-order-id'], 3);
  assert.doesNotThrow(() => checkSortOrders({}, 2));
  assert.throws(() => checkSortOrders({
    'sort-orders': [
      { 'order-id': 0, fields: [] },
      { 'order-id': 0, fields: [] },
    ],
  }, 2), /Duplicate sort order ID/);
  assert.throws(() => checkSortOrders({
    'sort-orders': [{ 'order-id': 0, fields: [sortField(1)] }],
  }, 2), /reserved for the unsorted order/);
  assert.throws(() => checkSortOrders({
    'sort-orders': [{ 'order-id': 1, fields: [] }],
  }, 2), /reserved for the unsorted order/);
  assert.throws(() => checkSortOrders({
    'sort-orders': [{ 'order-id': 1, fields: [{
      ...sortField(1), direction: 'sideways',
    }] }],
  }, 2), /Invalid sort direction/);
  assert.throws(() => checkSortOrders({
    'sort-orders': [{ 'order-id': 1, fields: [{
      ...sortField(1), 'null-order': 'middle',
    }] }],
  }, 2), /Invalid sort null order/);
  assert.throws(() => checkSortOrders({
    'sort-orders': [{ 'order-id': 1, fields: [sortField(1)] }],
    'default-sort-order-id': 5,
  }, 2), /Missing default sort order 5/);
  assert.throws(() => checkSortOrders({
    'sort-orders': [{ 'order-id': 1, fields: [{
      'source-ids': [1, 2], ...sortField(undefined),
    }] }],
  }, 1), /Invalid partition or sort source IDs/);
});

test('checks Java-compatible integral truncate widths', () => {
  const intSchema = schema(scalar(1, 'id', 'int'));
  const longSchema = schema(scalar(1, 'id', 'long'));
  validatePartitionWrite(intSchema, spec(field(1, 'id', 'truncate[4]')), 2);
  validatePartitionWrite(intSchema, spec(field(1, 'id')), 2);
  validatePartitionWrite(intSchema, spec({
    'source-ids': [1, 2], 'field-id': 1000, name: 'p',
    transform: 'truncate[3]',
  }), 2);
  validatePartitionWrite(intSchema, spec(field(1, 'id', 'truncate[3]')), 2,
    undefined, false);
  assert.doesNotThrow(() => validatePartitionWrite(intSchema,
    spec(field(1, 'id', 'truncate[3]')), 2));
  assert.throws(() => validatePartitionWrite(intSchema,
    spec(field(1, 'id', 'truncate[3]')), 2, undefined, true),
  /power-of-two int truncate width/);
  assert.throws(() => validatePartitionWrite(longSchema,
    spec(field(1, 'id', 'truncate[3]')), 2, undefined, true),
  /power-of-two long truncate width/);
  validatePartitionWrite(schema(scalar(1, 'id', 'string')),
    spec(field(1, 'id', 'truncate[4]')), 2, new Map([['id', 'int']]));
  validatePartitionWrite(
    schema(scalar(1, 'id', 'string')),
    spec(field(1, 'id', 'truncate[4]')),
    2,
    new Map([['id', 'int']]),
    true,
  );
  validatePartitionWrite(
    schema(scalar(1, 'id', 'string')),
    spec(field(1, 'id', 'truncate[4]')),
    2,
    new Map([['id', 'long']]),
    true,
  );
  validatePartitionWrite(
    intSchema,
    spec(field(99, 'missing', 'truncate[3]')),
    2,
  );
  validatePartitionWrite(schema(scalar(1, 'id', 'string')),
    spec(field(1, 'id', 'truncate[3]')), 2);
  assert.throws(() => validatePartitionWrite(intSchema,
    spec(field(1, 'id', 'truncate[0]')), 2), /Invalid transform truncate\[0\]/);
  validatePartitionWrite(intSchema, spec(field(1, 'id', 'truncate[bad]')), 2);
  validatePartitionWrite(
    intSchema,
    spec(field(1, 'id', 'truncate[bad]')),
    2,
    undefined,
    true,
  );
  validatePartitionWrite(
    intSchema,
    spec({
      'source-ids': [1, 2],
      'field-id': 1000,
      name: 'multi',
      transform: 'truncate[3]',
    }),
    2,
    undefined,
    true,
  );

  const wide = {
    'order-id': 1,
    fields: [sortField(1, 'truncate[2147483647]')],
  };
  assert.equal(canWriteSortOrder(intSchema, wide, 1), false);
  assert.equal(canWriteSortOrder(intSchema, wide, 4), true);
  assert.equal(canWriteSortOrder(longSchema, wide, 1), true);
  assert.equal(canWriteSortOrder(
    intSchema,
    { 'order-id': 0, fields: [] },
    1,
  ), true);
  assert.throws(() => validateSortOrderWrite(intSchema, wide, 1),
    /requires an int truncate width/);
  assert.doesNotThrow(() => validateSortOrderWrite(intSchema, wide, 4));
});

test('resolves nested partition names and collection aliases', () => {
  const nested = schema(
    scalar(1, 'id', 'int'),
    scalar(2, 'items', {
      type: 'list',
      'element-id': 3,
      'element-required': false,
      element: {
        type: 'struct',
        fields: [scalar(4, 'code', 'int')],
      },
    }),
    scalar(5, 'lookup', {
      type: 'map',
      'key-id': 6,
      key: { type: 'struct', fields: [scalar(7, 'keyCode', 'int')] },
      'value-id': 8,
      value: { type: 'struct', fields: [scalar(9, 'code', 'int')] },
      'value-required': false,
    }),
  );

  assert.doesNotThrow(() => validatePartitionNames(nested, [spec(
    field(4, 'items.code'),
    field(9, 'lookup.code'),
    field(7, 'lookup.key.keyCode'),
    {
      'source-ids': [4, 9],
      'field-id': 1010,
      name: 'combined',
      transform: 'custom',
    },
  )]));
  assert.throws(() => validatePartitionNames(
    nested,
    [spec(field(1, 'items.code'))],
  ),
    /conflicts with a different schema column/);
  assert.doesNotThrow(() => validatePartitionNames(
    nested,
    [spec(field(99, 'items.code'))],
  ));
  assert.doesNotThrow(() => validatePartitionNames(
    nested,
    [spec(field(4, 'unmatched'))],
  ));
  assert.doesNotThrow(() => validatePartitionNames(nested, [spec({
    'source-ids': [1, 2], 'field-id': 1011, name: 'multi', transform: 'custom',
  })]));
  assert.doesNotThrow(() => validatePartitionNames(nested, []));
});
