import assert from 'node:assert/strict';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import {
  createFunctionMetadata,
  functionDefinitionId,
  functionSql,
  functionVersion,
  parseFunctionMetadata,
  replaceFunctionDefinition,
  rollbackFunctionDefinition,
} from '../../dist/entrypoints/catalog-metadata.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import {
  at,
  document,
  nestedParameter,
  ref,
  representation,
  signature,
  utc,
} from './function-fixture.mjs';

test(
  'creates, replaces, and rolls back one overload while keeping others and their history',
  () => {
    const input = (type, sql) => ({
      parameters: [{ name: 'x', type }],
      returnType: type,
      representations: [representation('spark', sql)],
    });
    const original = createFunctionMetadata(
      [input('int', 'x + 1'), input('decimal(9,2)', 'x * 2')],
      {
        now: utc,
        secure: true,
        location: 'file:///warehouse/score',
      },
    );
    assert.deepEqual(original['definition-log'], [
      at(utc, ref('int', 1), ref('decimal(9, 2)', 1)),
    ]);
    const replaced = replaceFunctionDefinition(
      original,
      ['int'],
      {
        representations: [representation('spark', 'x + 2')],
        deterministic: true,
        onNullInput: 'return-null',
      },
      utc,
    );
    assert.equal(functionSql(original, 'int', 'spark').sql, 'x + 1');
    assert.equal(functionSql(replaced, 'int', 'spark').sql, 'x + 2');
    assert.equal(functionSql(replaced, ['decimal(9,2)'], 'spark').sql, 'x * 2');
    assert.equal(functionVersion(replaced, 'int').deterministic, true);
    const rolled = rollbackFunctionDefinition(replaced, 'int', 1, utc);
    assert.equal(rolled['function-uuid'], original['function-uuid']);
    assert.deepEqual(rolled['definition-log'], [
      at(utc, ref('int', 1), ref('decimal(9, 2)', 1)),
      at(utc + 1n, ref('int', 2), ref('decimal(9, 2)', 1)),
      at(utc + 2n, ref('int', 1), ref('decimal(9, 2)', 1)),
    ]);
    const reopened = parseFunctionMetadata(stringifyIcebergJson(rolled));
    assert.equal(functionSql(reopened, 'int', 'spark').sql, 'x + 1');
    assert.equal(
      functionSql(reopened, 'int', 'spark', { asOf: utc + 1n }).sql,
      'x + 2',
    );
    const next = replaceFunctionDefinition(
      reopened,
      'int',
      { representations: [representation('spark', 'x + 3')] },
      utc,
    );
    assert.equal(functionVersion(next, 'int')['version-id'], 3);
    assert.throws(
      () => rollbackFunctionDefinition(next, 'int', 99),
      /Unknown function version 99/,
    );
    assert.throws(
      () => createFunctionMetadata([input('int', 'x'), input('int', 'x')]),
      /Duplicate function definition ID int/,
    );
  },
);

test(
  'reads gzip UDF metadata with exact timestamps and selects stored versions and SQL dialects',
  () => {
    const raw = document();
    const json = stringifyIcebergJson(raw);
    const plain = parseFunctionMetadata(json);
    const metadata = parseFunctionMetadata(gzipSync(json));
    assert.deepEqual(plain, metadata);
    assert.equal(metadata.secure, true);
    assert.equal(metadata.doc, raw.doc);
    assert.deepEqual(metadata.properties, raw.properties);
    assert.equal(metadata.definitions[0].parameters[0].doc, 'An input');
    assert.equal(metadata.definitions[0]['return-nullable'], true);
    assert.equal(metadata.definitions[1]['return-nullable'], false);
    assert.deepEqual(metadata.definitions[1]['return-type'], {
      type: 'struct',
      fields: [{ name: 'score', type: 'long' }],
    });
    const type = metadata.definitions[1].parameters[0].type;
    assert.deepEqual(type, {
      type: 'list',
      element: { type: 'map', key: 'string', value: 'decimal(9, 2)' },
    });
    assert.equal(functionDefinitionId([type]), signature);
    assert.equal(
      functionDefinitionId([{ type: 'struct', fields: [{ name: 'a', type }] }]),
      'struct<a:' + signature + '>',
    );
    assert.equal(functionDefinitionId([]), '');
    assert.throws(
      () => functionDefinitionId(['bogus']),
      /Invalid function type/,
    );
    assert.equal(functionSql(metadata, ['int'], 'TRINO').sql, ' x + 2 ');
    assert.equal(
      functionSql(metadata, ['int'], 'spark', { versionId: 2 }).sql,
      'x + 2',
    );
    assert.equal(
      functionSql(metadata, [type], 'spark', { asOf: utc + 1n }).sql,
      'SELECT explode(items)',
    );
    assert.equal(
      functionSql(metadata, 'int', 'trino', { asOf: utc + 2n }).sql,
      'x + 1',
    );
    assert.equal(functionVersion(metadata, 'int').deterministic, true);
    assert.equal(
      functionVersion(metadata, 'int')['on-null-input'],
      'return-null',
    );
    const before = functionVersion(metadata, 'int', { versionId: 1 });
    assert.equal(before['timestamp-ms'], utc);
    assert.equal(before.deterministic, false);
    assert.equal(before['on-null-input'], 'call');
    assert.equal(metadata['definition-log'][3]['timestamp-ms'], utc + 3n);
    assert.throws(
      () => functionVersion(metadata, signature, { asOf: utc + 2n }),
      /No retained function definition/,
    );
    assert.throws(
      () => functionVersion(metadata, 'int', { versionId: 1, asOf: utc }),
      /Choose either/,
    );
    assert.throws(
      () => functionVersion(metadata, ['long']),
      /Unknown function definition/,
    );
    assert.throws(
      () => functionSql(metadata, 'int', 'spark', { versionId: 1 }),
      /has no spark SQL/,
    );
  },
);

test(
  'canonicalizes parameterized types and distinguishes escaped struct fields',
  () => {
    const parameters = [
      'DECIMAL( 09 , 2 )',
      'fixed[ 4 ]',
      'GEOMETRY ( srid: 3857 )',
      'geography',
    ];
    const canonical =
      'decimal(9, 2),fixed[4],geometry(srid: ' +
      '3857),geography(OGC:CRS84, spherical)';
    assert.equal(functionDefinitionId(parameters), canonical);
    assert.equal(functionDefinitionId(['geometry']), 'geometry(OGC:CRS84)');
    assert.notEqual(
      functionDefinitionId(['geometry(srid:3857)']),
      functionDefinitionId(['geometry(srid: 3857)']),
    );
    const struct = (...names) => ({
      type: 'struct',
      fields: names.map((name) => ({ name, type: 'int' })),
    });
    assert.equal(
      functionDefinitionId([struct('a:int,b')]),
      String.raw`struct<a\:int\,b:int>`,
    );
    assert.equal(
      functionDefinitionId([struct('a', 'b')]),
      'struct<a:int,b:int>',
    );
    assert.equal(
      functionDefinitionId([struct(String.raw`a\< b>`)]),
      String.raw`struct<a\\\< b\>:int>`,
    );

    const raw = document();
    raw.definitions[0].parameters = parameters.map((type, index) => ({
      name: 'x' + index,
      type,
    }));
    raw.definitions[0]['definition-id'] = canonical;
    const metadata = parseFunctionMetadata(stringifyIcebergJson(raw));
    assert.equal(functionVersion(metadata, parameters)['version-id'], 2);
  },
);

test(
  'reads version 1 compact decimal signatures and canonicalizes their history',
  () => {
    const raw = document();
    const legacy = 'list<map<string,decimal(9,2)>>';
    raw.definitions[1]['definition-id'] = legacy;
    raw['definition-log'][1]['definition-versions'][1]['definition-id'] =
      legacy;
    raw['definition-log'][3]['definition-versions'][1]['definition-id'] =
      legacy;
    const read = () => parseFunctionMetadata(stringifyIcebergJson(raw));
    const metadata = read();
    assert.equal(metadata.definitions[1]['definition-id'], signature);
    assert.equal(
      functionSql(metadata, [nestedParameter], 'spark', { asOf: utc + 1n }).sql,
      'SELECT explode(items)',
    );

    const next = replaceFunctionDefinition(
      metadata,
      signature,
      {
        representations: [
          representation('spark', 'SELECT explode(items) LIMIT 1'),
        ],
      },
      utc + 4n,
    );
    assert.equal(functionVersion(next, signature)['version-id'], 2);
    assert.ok(!stringifyIcebergJson(next).includes(legacy));
    assert.deepEqual(next['definition-log'].at(-1)['definition-versions'], [
      ref('int', 2),
      ref(signature, 2),
    ]);
    raw['definition-log'][1]['definition-versions'].push(ref(signature, 1));
    assert.throws(read, /Duplicate function definition in history/);
    raw.definitions.push({ ...raw.definitions[1], 'definition-id': signature });
    assert.throws(read, /Duplicate function definition ID/);
  },
);

test(
  'canonicalizes negative decimal scales in function signatures, return types, and history',
  () => {
    const parameter = {
      type: 'list',
      element: { type: 'map', key: 'string', value: 'DECIMAL( 09 , -020 )' },
    };
    const canonical = 'list<map<string,decimal(9, -20)>>';
    const legacy = 'list<map<string,decimal(9,-20)>>';
    const returnType = {
      type: 'struct',
      fields: [
        { name: 'value', type: 'decimal(38,-1)' },
        { name: 'smallest_scale', type: 'decimal(1,-2147483648)' },
      ],
    };
    assert.equal(functionDefinitionId([parameter]), canonical);
    const created = createFunctionMetadata(
      [
        {
          parameters: [{ name: 'x', type: parameter }],
          returnType,
          representations: [representation('spark', 'x')],
        },
      ],
      { now: utc },
    );
    assert.equal(created.definitions[0]['definition-id'], canonical);
    assert.deepEqual(created.definitions[0]['return-type'], {
      type: 'struct',
      fields: [
        { name: 'value', type: 'decimal(38, -1)' },
        { name: 'smallest_scale', type: 'decimal(1, -2147483648)' },
      ],
    });

    const raw = structuredClone(created);
    raw.definitions[0]['definition-id'] = legacy;
    raw['definition-log'] = [at(utc, ref(legacy, 1))];
    const reopened = parseFunctionMetadata(stringifyIcebergJson(raw));
    const replaced = replaceFunctionDefinition(
      reopened,
      [parameter],
      {
        representations: [representation('spark', 'f(x)')],
      },
      utc,
    );
    const final = parseFunctionMetadata(stringifyIcebergJson(replaced));
    assert.deepEqual(final['definition-log'], [
      at(utc, ref(canonical, 1)),
      at(utc + 1n, ref(canonical, 2)),
    ]);
    assert.deepEqual(
      final.definitions[0]['return-type'],
      created.definitions[0]['return-type'],
    );
    assert.equal(
      functionSql(final, [parameter], 'spark', { asOf: utc }).sql,
      'x',
    );
    assert.equal(functionSql(final, canonical, 'spark').sql, 'f(x)');
    for (const invalid of [
      'decimal(0, -1)',
      'decimal(39, -2)',
      'decimal(1, -2147483649)',
    ]) {
      assert.throws(
        () => functionDefinitionId([invalid]),
        /Invalid function type/,
      );
    }
  },
);

test(
  'rejects invalid function types, duplicate signatures, dialects, and ambiguous history',
  () => {
    const invalid = [
      [
        (value) => {
          value['format-version'] = 2;
        },
        /Unsupported Iceberg function format version/,
      ],
      [
        (value) => {
          value.definitions[0]['definition-id'] = 'long';
        },
        /canonical function definition ID/,
      ],
      [
        (value) => {
          value.definitions[0].parameters[0].type = 'geometry("srid:3857")';
        },
        /Invalid function type/,
      ],
      [
        (value) => {
          value.definitions[0].parameters[0].type = 'bogus';
        },
        /Invalid function type/,
      ],
      [
        (value) => {
          value.definitions[1]['return-type'] = 'long';
        },
        /requires a struct return type/,
      ],
      [
        (value) => {
          value.definitions.push(value.definitions[0]);
        },
        /Duplicate function definition ID/,
      ],
      [
        (value) => {
          value.definitions[1]['specific-name'] = 'score_int';
        },
        /Duplicate function specific name/,
      ],
      [
        (value) => {
          value.definitions[0]['current-version-id'] = 5;
        },
        /Missing current version/,
      ],
      [
        (value) => {
          value.definitions[0].versions.push(value.definitions[0].versions[1]);
        },
        /Duplicate version ID/,
      ],
      [
        (value) => {
          value.definitions[0].versions[1].representations.push(
            representation('TRINO', 'x'),
          );
        },
        /duplicate function SQL dialect/,
      ],
      [
        (value) => {
          value['definition-log'][0]['definition-versions'].push(ref('int', 2));
        },
        /Duplicate function definition in history/,
      ],
      [
        (value) => {
          value['definition-log'][0]['timestamp-ms'] = 1n << 63n;
        },
        /Invalid signed 64-bit integer/,
      ],
    ];
    for (const [change, expected] of invalid) {
      const raw = document();
      change(raw);
      assert.throws(
        () => parseFunctionMetadata(stringifyIcebergJson(raw)),
        expected,
      );
    }
    const raw = document();
    delete raw.secure;
    raw.definitions[0].parameters = [];
    raw.definitions[0]['definition-id'] = '';
    raw['definition-log'] = [at(utc, ref('', 2), ref('unretained', 1))];
    const metadata = parseFunctionMetadata(stringifyIcebergJson(raw));
    assert.equal(metadata.secure, false);
    assert.equal(functionVersion(metadata, [], { asOf: utc })['version-id'], 2);
  },
);
