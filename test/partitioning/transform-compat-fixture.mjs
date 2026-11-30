const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'region', type: 'long', required: true },
    { id: 3, name: 'zone', type: 'string', required: false },
  ],
};

const partitionSpec = {
  'spec-id': 0,
  fields: [
    {
      'source-id': 2,
      'field-id': 1000,
      name: 'region_key',
      transform: 'identity',
    },
    {
      'source-id': 3,
      'field-id': 1001,
      name: 'zone_key',
      transform: 'identity',
    },
  ],
};

const sortOrder = {
  'order-id': 1,
  fields: [
    {
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-last',
    },
  ],
};

const first = 9_007_199_254_740_997n;

const second = first + 2n;

const survivor = { id: 1, region: second, zone: null };

function markUnfamiliar(metadata) {
  metadata = structuredClone(metadata);
  metadata['partition-specs'][0].fields[0] = {
    'source-ids': [2, 1],
    'field-id': 1000,
    name: 'region_key',
    transform: 'custom_region[2]',
  };
  const order = metadata['sort-orders'].find(
    (order) => order['order-id'] === 1,
  );
  if (order) {
    order.fields[0] = {
      'source-ids': [1, 2],
      transform: 'custom_order',
      direction: 'asc',
      'null-order': 'nulls-last',
    };
  }
  return metadata;
}

export {
  first,
  markUnfamiliar,
  partitionSpec,
  schema,
  second,
  sortOrder,
  survivor,
};
