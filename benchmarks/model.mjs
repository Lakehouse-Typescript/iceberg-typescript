export const baseFields = [
  { id: 1, name: 'id', type: 'int', required: true },
  { id: 2, name: 'amount', type: 'int', required: true },
];
export const partitionField = {
  id: 3,
  name: 'shard',
  type: 'int',
  required: true,
};
export const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 3, 'field-id': 1000, name: 'shard', transform: 'identity' },
  ],
};
export const wideFields = Array.from({ length: 14 }, (_, index) => ({
  id: index + 3,
  name: `col${index}`,
  type: index < 6 ? 'int' : 'string',
  required: index % 3 !== 1,
}));
export const structField = {
  id: 17,
  name: 'detail',
  required: false,
  type: {
    type: 'struct',
    fields: [
      { id: 18, name: 'score', type: 'int', required: true },
      { id: 19, name: 'label', type: 'string', required: false },
    ],
  },
};

export const schema = (fields = baseFields) => ({
  type: 'struct',
  'schema-id': 0,
  fields,
});
export const standardColumns = ['id', 'amount'];
export const properties = {
  'write.parquet.compression-codec': 'snappy',
  'commit.manifest-merge.enabled': 'false',
};
export const layout = { batchSize: 8192, concurrency: 1 };
export const baseRow = (id) => ({ id, amount: (id * 19) % 1009 });
export const partitionRow = (id) => ({
  ...baseRow(id),
  shard: Math.floor(id / 4096),
});
export function wideRow(id) {
  const row = baseRow(id);
  for (const [index, field] of wideFields.entries()) {
    row[field.name] = (() => {
      if (!field.required && id % 13 === 0) {
        return null;
      }
      if (index < 6) {
        return (id * (index + 5)) % 4093;
      }
      return `segment-${index}-${id % 1021}`;
    })();
  }
  row.detail =
    id % 11 === 0
      ? null
      : { score: id % 193, label: id % 7 === 0 ? null : `tag-${id % 5}` };
  return row;
}

export const range = (lo, hi, column = 'id') => ({
  type: 'range',
  column,
  lo,
  hi,
});
export const eq = (column, value) => ({ type: 'eq', column, value });
export function filterFunction(filter) {
  if (!filter) {
    return () => true;
  }
  if (filter.type === 'range') {
    return (row) =>
      row[filter.column] >= filter.lo && row[filter.column] < filter.hi;
  }
  if (filter.type === 'eq') {
    return (row) => row[filter.column] === filter.value;
  }
  if (filter.type === 'in') {
    const values = new Set(filter.values);
    return (row) => values.has(row[filter.column]) !== Boolean(filter.negated);
  }
  throw new Error(`Unknown filter type ${filter.type}`);
}

export function scanPredicate(filter) {
  if (!filter) {
    return undefined;
  }
  const { type, column } = filter;
  if (type === 'eq') {
    return { op: 'eq', column, value: filter.value };
  }
  if (type === 'range') {
    return {
      op: 'and',
      predicates: [
        { op: 'gte', column, value: filter.lo },
        { op: 'lt', column, value: filter.hi },
      ],
    };
  }
  if (type === 'in') {
    const predicate = { op: 'in', column, values: filter.values };
    return filter.negated ? { op: 'not', predicate } : predicate;
  }
  throw new Error(`Unknown filter type ${type}`);
}

export function valueHash(value) {
  if (value == null) {
    return 0x76ef1a23;
  }
  if (typeof value === 'number') {
    return Math.imul(value, 0xa193d31f) >>> 0;
  }
  if (typeof value === 'string') {
    let hash = 0x811c9dc5;
    for (let index = 0; index < value.length; index++) {
      hash = Math.imul(hash ^ value.charCodeAt(index), 0x01000193);
    }
    return hash >>> 0;
  }
  return (Math.imul(valueHash(value.score), 31) + valueHash(value.label)) >>> 0;
}

export function addScanRow(result, id, hashes) {
  result[0]++;
  result[1] += Math.imul(id, 0x9e3779b1) >>> 0;
  let hash = id >>> 0;
  for (const value of hashes) {
    hash = Math.imul(hash ^ value, 0x01000193);
  }
  result[2] += hash >>> 0;
}

export function expectedScan(
  rows,
  columns,
  { filter, keep = () => true, end = rows.length, limit = Infinity } = {},
) {
  const accept = filterFunction(filter);
  const result = [0, 0, 0];
  for (let index = 0; index < end && result[0] < limit; index++) {
    const row = rows[index];
    if (accept(row) && keep(row)) {
      addScanRow(
        result,
        row.id,
        columns.map((column) => valueHash(row[column])),
      );
    }
  }
  return result;
}
