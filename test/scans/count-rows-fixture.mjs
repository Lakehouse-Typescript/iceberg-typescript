import assert from 'node:assert/strict';
import { localFileIO } from '../../dist/entrypoints/storage.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
  ],
};

const rows = [
  { id: 1n, label: 'a' },
  { id: 2n, label: null },
  { id: 3n, label: 'b' },
  { id: 4n, label: 'a' },
];

function forbidDataReads(paths) {
  const data = new Set(paths);
  const check = (location) =>
    assert.ok(!data.has(location), `Opened data file ${location}`);
  return {
    read(location, ...args) {
      check(location);
      return localFileIO.read(location, ...args);
    },
    size(location, ...args) {
      check(location);
      return localFileIO.size(location, ...args);
    },
    readRange(location, ...args) {
      check(location);
      return localFileIO.readRange(location, ...args);
    },
  };
}

export { forbidDataReads, rows, schema };
