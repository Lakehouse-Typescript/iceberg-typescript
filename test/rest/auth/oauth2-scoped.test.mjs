import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RestCatalog,
  createMetadata,
  stringifyIcebergJson,
} from '../../../dist/index.js';
import { RestOAuth2Error } from '../../../dist/entrypoints/rest.js';
import {
  accessType,
  authenticationFailure,
  catalogUrl,
  exchangeGrant,
  fixtures,
  identifier,
  json,
  tokenUrl,
} from '../oauth2-fixture.mjs';

test(
  'OAuth2 exchanges scoped table and view credentials lazily at the configured endpoint',
  async () => {
    const jwtType = 'urn:ietf:params:oauth:token-type:jwt';
    const idType = 'urn:ietf:params:oauth:token-type:id_token';
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    const table = createMetadata('file:///warehouse/test/events', schema);
    const view = {
      'view-uuid': 'e55e6123-67e9-4f3f-8d7c-9606a6c3f42d',
      'format-version': 1,
      location: 'file:///warehouse/test/view',
      schemas: [schema],
      'current-version-id': 1,
      versions: [
        {
          'version-id': 1,
          'schema-id': 0,
          'timestamp-ms': 1,
          summary: {},
          'default-namespace': ['test'],
          representations: [{ type: 'sql', dialect: 'spark', sql: 'SELECT 1' }],
        },
      ],
      'version-log': [{ 'version-id': 1, 'timestamp-ms': 1 }],
    };
    const forms = [];
    let credentialCalls = 0;
    const catalog = await RestCatalog.connect(catalogUrl, {
      oauth2: {
        ...fixtures,
        tokenHeaders: { 'x-issuer-only': 'token-routing' },
      },
      async fetch(url, request) {
        const authorization = request.headers.get('authorization');
        if (url.href === tokenUrl) {
          assert.equal(request.headers.get('x-issuer-only'), 'token-routing');
          const form = Object.fromEntries(new URLSearchParams(request.body));
          if (form.grant_type === 'client_credentials') {
            return json({ access_token: 'catalog', token_type: 'Bearer' });
          }
          assert.equal(authorization, 'Bearer catalog');
          forms.push(form);
          return json({
            access_token: `scoped-${forms.length}`,
            token_type: 'Bearer',
          });
        }
        assert.equal(url.origin, catalogUrl);
        assert.equal(request.headers.get('x-issuer-only'), null);
        if (url.pathname === '/v1/config') {
          assert.equal(authorization, 'Bearer catalog');
          return json({
            overrides: {
              'oauth2-server-uri': 'https://untrusted.invalid/token',
            },
          });
        }
        if (url.pathname.endsWith('/credentials')) {
          credentialCalls++;
          if (credentialCalls === 1) {
            assert.equal(authorization, 'Bearer scoped-1');
            return authenticationFailure();
          }
          if (credentialCalls <= 3) {
            assert.equal(authorization, 'Bearer scoped-2');
          } else {
            assert.equal(authorization, 'Bearer direct');
          }
          return json({ 'storage-credentials': [] });
        }
        if (url.pathname.includes('/views/')) {
          if (request.method === 'POST') {
            const { updates } = JSON.parse(request.body);
            assert.equal(
              authorization,
              updates[0].action === 'remove-properties'
                ? 'Bearer view-direct'
                : 'Bearer scoped-3',
            );
            view.properties = updates[0].updates ?? {};
          } else {
            assert.equal(authorization, 'Bearer catalog');
          }
          return json({
            metadata: view,
            'metadata-location': view.location + '/metadata/v1.metadata.json',
            config: { [jwtType]: 'view-subject' },
          });
        }
        assert.equal(
          authorization,
          request.method === 'GET' ? 'Bearer catalog' : 'Bearer scoped-2',
        );
        return new Response(
          stringifyIcebergJson({
            metadata: table,
            'metadata-location': table.location + '/metadata/v1.metadata.json',
            config: { [jwtType]: 'ignored-subject', [idType]: 'table-subject' },
          }),
        );
      },
    });
    const loaded = await catalog.loadTableMetadata(identifier);
    assert.equal(forms.length, 0);
    await catalog.loadTableCredentials(identifier, {
      authConfig: loaded.config,
    });
    await catalog.loadTableCredentials(identifier, {
      authConfig: loaded.config,
    });
    await catalog.loadTableCredentials(identifier, {
      authConfig: { ...loaded.config, token: 'direct' },
    });
    await catalog.commitTable(
      {
        identifier,
        requirements: [],
        updates: [{ action: 'set-properties', updates: { key: 'value' } }],
      },
      { authConfig: loaded.config },
    );
    await catalog.replaceView(identifier, {
      schema,
      representations: view.versions[0].representations,
      properties: { changed: 'yes' },
    });
    await catalog.commitView(
      {
        identifier,
        updates: [{ action: 'remove-properties', removals: ['changed'] }],
      },
      { token: 'view-direct', authConfig: { [jwtType]: 'view-subject' } },
    );
    const exchange = {
      grant_type: exchangeGrant,
      actor_token: 'catalog',
      actor_token_type: accessType,
      requested_token_type: accessType,
    };
    assert.deepEqual(forms, [
      {
        ...exchange,
        subject_token: 'table-subject',
        subject_token_type: idType,
      },
      {
        ...exchange,
        subject_token: 'table-subject',
        subject_token_type: idType,
      },
      {
        ...exchange,
        subject_token: 'view-subject',
        subject_token_type: jwtType,
      },
    ]);
  },
);

test(
  'OAuth2 scoped credentials require a caller-configured exchange endpoint',
  async () => {
    const jwtType = 'urn:ietf:params:oauth:token-type:jwt';
    const authConfig = {
      [jwtType]: 'scoped-subject',
      'oauth2-server-uri': 'https://untrusted.invalid/token',
    };
    const refused = await RestCatalog.connect(catalogUrl, {
      token: 'catalog',
      async fetch(url) {
        assert.equal(url.pathname, '/v1/config');
        return json({ overrides: { 'oauth2-server-uri': tokenUrl } });
      },
    });
    await assert.rejects(
      refused.loadTableCredentials(identifier, { authConfig }),
      (error) =>
        error instanceof RestOAuth2Error &&
        error.code === 'missing_scoped_token_endpoint',
    );
    const insecure = await RestCatalog.connect(catalogUrl, {
      token: 'catalog',
      properties: { 'oauth2-server-uri': 'http://insecure.invalid/token' },
      async fetch(url) {
        assert.equal(url.pathname, '/v1/config');
        return json({});
      },
    });
    await assert.rejects(
      insecure.commitTable(
        { identifier, requirements: [], updates: [] },
        { authConfig },
      ),
      (error) =>
        error instanceof RestOAuth2Error &&
        error.code === 'invalid_scoped_token_endpoint',
    );
    const trusted = await RestCatalog.connect(catalogUrl, {
      token: 'catalog',
      properties: { 'oauth2-server-uri': tokenUrl },
      async fetch(url, request) {
        if (url.href === tokenUrl) {
          assert.equal(request.headers.get('authorization'), 'Bearer catalog');
          const form = new URLSearchParams(request.body);
          assert.equal(form.get('subject_token'), authConfig[jwtType]);
          assert.equal(form.get('subject_token_type'), jwtType);
          return json({ access_token: 'scoped', token_type: 'Bearer' });
        }
        assert.equal(url.origin, catalogUrl);
        if (url.pathname === '/v1/config') {
          return json({});
        }
        assert.equal(request.headers.get('authorization'), 'Bearer scoped');
        return json({ 'storage-credentials': [] });
      },
    });
    assert.deepEqual(
      await trusted.loadTableCredentials(identifier, { authConfig }),
      [],
    );
  },
);
