export const fields = [
  { id: 1, name: 'id', type: 'int', required: true },
  { id: 2, name: 'service', type: 'string', required: true },
  { id: 3, name: 'path', type: 'string', required: true },
  { id: 4, name: 'request_id', type: 'string', required: true },
  { id: 5, name: 'status', type: 'int', required: true },
  { id: 6, name: 'note', type: 'string', required: false },
];

export function* fixture(rowCount, shape) {
  for (let id = 0; id < rowCount; id++) {
    const repetitive = shape === 'repetitive';
    const unicode = shape === 'unicode';
    let note = `region-${id % (repetitive ? 3 : 137)}`;
    if (unicode) {
      note = ['', 'é', 'e\u0301', '🌍'][id % 4];
    }
    if (id % 11 === 0) {
      note = null;
    }
    yield {
      id,
      service: `service-${id % 31}`,
      path: `${unicode ? '/花束/é' : '/api/v1/items'}/` +
        (id % (repetitive ? 8 : 100003)),
      request_id: `req-${unicode ? '🍋-' : ''}` +
        (id % (repetitive ? 16 : rowCount)).toString(16).padStart(8, '0'),
      status: id % 100 === 0 ? 503 : 200,
      note,
    };
  }
}

export function valueHash(value) {
  if (value === null || value === undefined) {return 0x76ef1a23;}
  if (typeof value === 'number') {return value | 0;}
  if (typeof value !== 'string') {
    throw new Error(`Unexpected value ${typeof value}`);
  }
  let hash = 0x811c9dc5;
  for (let index = 0; index < value.length; index++) {
    hash = Math.imul(hash ^ value.charCodeAt(index), 0x01000193);
  }
  return hash;
}
