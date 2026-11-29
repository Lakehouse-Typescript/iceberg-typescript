const utc = 9_007_199_254_740_993n;

const representation = (dialect, sql) => ({ type: 'sql', dialect, sql });

const version = (id, time, ...representations) => ({
  'version-id': id,
  'timestamp-ms': time,
  representations,
});

const ref = (definitionId, versionId) => ({
  'definition-id': definitionId,
  'version-id': versionId,
});

const at = (time, ...references) => ({
  'timestamp-ms': time,
  'definition-versions': references,
});

const nestedParameter = {
  type: 'list',
  'element-id': 8,
  'element-required': false,
  element: {
    type: 'map',
    'key-id': 9,
    key: 'string',
    'value-id': 10,
    value: 'decimal(9,2)',
  },
};

const signature = 'list<map<string,decimal(9, 2)>>';

function document() {
  return {
    'function-uuid': '0ac42ae1-5ccb-4121-b231-9584af4d6a50',
    'format-version': 1,
    secure: true,
    location: 'file:///warehouse/score',
    properties: { owner: 'analytics' },
    doc: 'Versioned scores',
    definitions: [
      {
        'definition-id': 'int',
        'specific-name': 'score_int',
        'function-type': 'udf',
        parameters: [{ name: 'x', type: 'int', doc: 'An input' }],
        'return-type': 'int',
        'current-version-id': 2,
        versions: [
          version(1, utc, representation('trino', 'x + 1')),
          {
            ...version(
              2,
              utc + 3n,
              representation('trino', ' x + 2 '),
              representation('spark', 'x + 2'),
            ),
            deterministic: true,
            'on-null-input': 'return-null',
          },
        ],
      },
      {
        'definition-id': signature,
        'specific-name': 'score_rows',
        'function-type': 'udtf',
        parameters: [{ name: 'items', type: nestedParameter }],
        'return-type': {
          type: 'struct',
          fields: [{ id: 11, name: 'score', type: 'long', required: true }],
        },
        'current-version-id': 1,
        'return-nullable': false,
        versions: [
          version(
            1,
            utc + 1n,
            representation('spark', 'SELECT explode(items)'),
          ),
        ],
      },
    ],
    'definition-log': [
      at(utc, ref('int', 1)),
      at(utc + 1n, ref('int', 1), ref(signature, 1)),
      at(utc + 2n, ref('int', 1)),
      at(utc + 3n, ref('int', 2), ref(signature, 1)),
    ],
  };
}

export { at, document, nestedParameter, ref, representation, signature, utc };
