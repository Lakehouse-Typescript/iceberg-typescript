import { signedBytes } from '../../dist/values/index.js';

const enabled = { 'write.parquet.shred-variants': 'true' };

const metadata = Uint8Array.of(1, 0, 0);

const raw = (type, bytes = []) => Uint8Array.of(type << 2, ...bytes);

const int = (type, value, width) =>
  raw(type, signedBytes(BigInt(value), width).reverse());

const short = (value) => {
  const bytes = Buffer.from(value, 'utf8');
  return Uint8Array.of((bytes.length << 2) | 1, ...bytes);
};

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'payload', type: 'variant', required: false },
  ],
};

const variant = (value, dictionary = metadata) => ({
  metadata: dictionary,
  value,
});

const rowsOf = (values) =>
  values.map((payload, index) => ({ id: BigInt(index), payload }));

const hex = (bytes) => Buffer.from(bytes).toString('hex');

const comparable = (value) =>
  value === null ? null : [hex(value.metadata), hex(value.value)];

const compareRows = (rows) =>
  rows.map(({ id, payload }) => [id, comparable(payload)]);

export {
  comparable,
  compareRows,
  enabled,
  int,
  raw,
  rowsOf,
  schema,
  short,
  variant,
};
