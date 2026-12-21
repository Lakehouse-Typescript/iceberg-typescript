import assert from 'node:assert/strict';
import test from 'node:test';
import {
  applicableMaintenancePolicyScopeHashes,
  applicablePolicyScopeKeys,
  maintenancePolicyPage,
  maintenancePolicyRow,
  maintenancePolicyScopeHash,
  maintenancePolicyScopeKey,
  minimumSafeMaintenanceAgeMs,
  newMaintenancePolicyId,
  normalizeMaintenancePolicyContent,
  normalizeMaintenancePolicyScope,
  normalizeMaintenancePolicyType,
  resolveApplicablePolicies,
  validateMaintenancePolicyPageOptions,
} from '../../dist/catalog/sql/maintenance/policies.js';

const types = [
  'system.snapshot-expiry',
  'system.orphan-file-removal',
  'system.data-compaction',
  'system.manifest-rewrite',
  'system.position-delete-rewrite',
  'system.equality-delete-conversion',
  'system.dangling-delete-removal',
];

const scope = {
  type: 'table',
  identifier: { namespace: ['team', 'db'], name: 'events' },
};

function policyRow(overrides = {}) {
  return {
    policy_id: '00000000-0000-4000-8000-000000000001',
    policy_type: 'system.snapshot-expiry',
    scope_json: JSON.stringify({ type: 'warehouse' }),
    policy_json: JSON.stringify({
      version: '1',
      enabled: true,
      config: { 'interval-ms': 60_000 },
    }),
    updated_at_ms: 1234,
    ...overrides,
  };
}

function invalid(run, code = 'INVALID_ARGUMENT') {
  assert.throws(run, { icebergCode: code });
}

test('normalizes maintenance policy types and scopes', () => {
  for (const type of types) {
    assert.equal(normalizeMaintenancePolicyType(type), type);
  }
  invalid(() => normalizeMaintenancePolicyType('unknown'));
  invalid(() => normalizeMaintenancePolicyType(undefined));

  assert.deepEqual(normalizeMaintenancePolicyScope({ type: 'warehouse' }), {
    type: 'warehouse',
  });
  assert.deepEqual(normalizeMaintenancePolicyScope({
    type: 'namespace',
    namespace: ['team', 'db'],
  }), { type: 'namespace', namespace: ['team', 'db'] });
  assert.deepEqual(normalizeMaintenancePolicyScope({
    type: 'table',
    identifier: { namespace: ['team', 'db'], name: 'events' },
  }), scope);
  invalid(() => normalizeMaintenancePolicyScope(null));
  invalid(() => normalizeMaintenancePolicyScope({ type: 'unknown' }));
  invalid(() => normalizeMaintenancePolicyScope({
    type: 'namespace',
    namespace: 'team',
  }));
  invalid(() => normalizeMaintenancePolicyScope({
    type: 'namespace',
    namespace: ['team.db'],
  }));
  invalid(() => normalizeMaintenancePolicyScope({
    type: 'table',
    identifier: { namespace: ['team'], name: ' ' },
  }));
});

test('validates each policy configuration family', () => {
  const configs = [
    ['system.snapshot-expiry', {
      'interval-ms': 60_000,
      'max-snapshot-age-ms': minimumSafeMaintenanceAgeMs,
      'min-snapshots-to-keep': 1,
      'disable-min-age-check': false,
      'clean-expired-metadata': true,
      'cleanup-level': 'metadata-only',
    }],
    ['system.orphan-file-removal', {
      'interval-ms': 60_000,
      'older-than-ms': minimumSafeMaintenanceAgeMs,
      'dry-run': false,
      'disable-min-age-check': true,
    }],
    ['system.data-compaction', {
      'interval-ms': 60_000,
      'target-file-size-bytes': 1024,
      'min-input-files': 2,
      'max-files-to-rewrite': 4,
    }],
    ['system.manifest-rewrite', {
      'interval-ms': 60_000,
      'target-size-bytes': 1024,
      content: 'deletes',
      'refresh-statistics': true,
      'skip-if-optimal': true,
    }],
    ['system.position-delete-rewrite', {
      'interval-ms': 60_000,
      'min-input-files': 2,
      'max-files-to-rewrite': 4,
      'rewrite-all': true,
      'rewrite-job-order': 'files-desc',
    }],
    ['system.equality-delete-conversion', { 'interval-ms': 60_000 }],
    ['system.dangling-delete-removal', { 'interval-ms': 60_000 }],
  ];
  for (const [type, config] of configs) {
    assert.deepEqual(
      normalizeMaintenancePolicyContent(type, {
        version: '1', enabled: true, config,
      }),
      { version: '1', enabled: true, config },
    );
  }
  assert.deepEqual(normalizeMaintenancePolicyContent(
    'system.equality-delete-conversion', { version: '1', enabled: false },
  ), { version: '1', enabled: false, config: {} });

  for (const cleanupLevel of ['none', 'metadata-only', 'all']) {
    assert.equal(normalizeMaintenancePolicyContent('system.snapshot-expiry', {
      version: '1', enabled: true, config: { 'cleanup-level': cleanupLevel },
    }).config['cleanup-level'], cleanupLevel);
  }
  for (const content of ['data', 'deletes', 'all']) {
    assert.equal(normalizeMaintenancePolicyContent('system.manifest-rewrite', {
      version: '1', enabled: true, config: { content },
    }).config.content, content);
  }
  for (const order of [
    'none', 'bytes-asc', 'bytes-desc', 'files-asc', 'files-desc',
  ]) {
    assert.equal(normalizeMaintenancePolicyContent(
      'system.position-delete-rewrite', {
        version: '1', enabled: true, config: { 'rewrite-job-order': order },
      },
    ).config['rewrite-job-order'], order);
  }
});

test('rejects invalid policy content and settings', () => {
  const normalize = (content) => normalizeMaintenancePolicyContent(
    'system.snapshot-expiry', content,
  );
  for (const value of [null, [], { version: '2', enabled: true }, {
    version: '1', enabled: 'yes',
  }]) {
    invalid(() => normalize(value));
  }
  invalid(() => normalize({ version: '1', enabled: true, config: null }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { unknown: true },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'clean-expired-metadata': 1 },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'cleanup-level': 'unknown' },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'min-snapshots-to-keep': '2' },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'min-snapshots-to-keep': 1.5 },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'min-snapshots-to-keep': 0 },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'interval-ms': 59_999 },
  }));
  invalid(() => normalize({
    version: '1', enabled: true, config: { 'max-snapshot-age-ms': 1 },
  }));
  assert.deepEqual(normalize({
    version: '1',
    enabled: true,
    config: { 'max-snapshot-age-ms': 1, 'disable-min-age-check': true },
  }).config, { 'max-snapshot-age-ms': 1, 'disable-min-age-check': true });
  invalid(() => normalizeMaintenancePolicyContent('system.manifest-rewrite', {
    version: '1', enabled: true, config: { content: 'metadata' },
  }));
  invalid(() => normalizeMaintenancePolicyContent('system.manifest-rewrite', {
    version: '1', enabled: true, config: { 'skip-if-optimal': 'yes' },
  }));

  let reads = 0;
  const changingConfig = Object.defineProperty({}, 'min-input-files', {
    enumerable: true,
    get() {
      reads += 1;
      return reads === 1 ? 2 : {};
    },
  });
  invalid(() => normalizeMaintenancePolicyContent('system.data-compaction', {
    version: '1', enabled: true, config: changingConfig,
  }));
});

test('normalizes applicable scopes and resolves policy inheritance', () => {
  const warehouse = { type: 'warehouse' };
  const namespace = { type: 'namespace', namespace: ['team', 'db'] };
  assert.deepEqual(applicablePolicyScopeKeys(warehouse), [
    maintenancePolicyScopeKey(warehouse),
  ]);
  assert.deepEqual(applicablePolicyScopeKeys(namespace), [
    maintenancePolicyScopeKey(warehouse),
    maintenancePolicyScopeKey({ type: 'namespace', namespace: ['team'] }),
    maintenancePolicyScopeKey(namespace),
  ]);
  const keys = applicablePolicyScopeKeys(scope);
  assert.equal(keys.length, 4);
  assert.equal(maintenancePolicyScopeHash(scope).length, 64);
  assert.equal(applicableMaintenancePolicyScopeHashes(scope).length, 4);
  assert.match(newMaintenancePolicyId(), /^[\da-f-]{36}$/u);

  const type = 'system.data-compaction';
  const policies = [
    {
      id: 'root', type, scope: warehouse,
      content: {
        version: '1', enabled: true, config: { 'interval-ms': 60_000 },
      },
      updatedAt: 10,
    },
    {
      id: 'namespace', type, scope: { type: 'namespace', namespace: ['team'] },
      content: {
        version: '1', enabled: false, config: { 'min-input-files': 2 },
      },
      updatedAt: 20,
    },
    {
      id: 'table', type, scope,
      content: {
        version: '1', enabled: true,
        config: { 'target-file-size-bytes': 1024 },
      },
      updatedAt: 15,
    },
    {
      id: 'unrelated', type, scope: { type: 'namespace', namespace: ['other'] },
      content: { version: '1', enabled: true, config: {} },
      updatedAt: 30,
    },
  ];
  assert.deepEqual(resolveApplicablePolicies(policies, scope), [{
    type,
    enabled: true,
    config: {
      'interval-ms': 60_000,
      'min-input-files': 2,
      'target-file-size-bytes': 1024,
    },
    appliedAt: 'table',
    policyId: 'table',
    updatedAt: 20,
  }]);
});

test('parses stored policy rows and creates scoped pages', () => {
  const first = policyRow();
  const second = policyRow({
    policy_id: '00000000-0000-4000-8000-000000000002',
    updated_at_ms: '5678',
  });
  assert.deepEqual(maintenancePolicyRow(first), {
    id: first.policy_id,
    type: 'system.snapshot-expiry',
    scope: { type: 'warehouse' },
    content: {
      version: '1',
      enabled: true,
      config: { 'interval-ms': 60_000 },
    },
    updatedAt: 1234,
  });
  const options = { pageToken: '', pageSize: 1 };
  const scopeKey = JSON.stringify(['catalog', 'maintenance-policies']);
  const page = maintenancePolicyPage([first, second], options, scopeKey);
  assert.equal(page.values.length, 1);
  assert.ok(page.nextPageToken);
  assert.deepEqual(validateMaintenancePolicyPageOptions(options, 'catalog'), {
    after: '',
    scope: scopeKey,
  });
  assert.deepEqual(
    validateMaintenancePolicyPageOptions({
      pageToken: page.nextPageToken,
      pageSize: 10,
    }, 'catalog'),
    { after: first.policy_id, scope: scopeKey },
  );
  assert.equal(
    maintenancePolicyPage([first], options, scopeKey).nextPageToken,
    null,
  );
});

test('rejects malformed stored policies, timestamps, and page tokens', () => {
  assert.throws(() => maintenancePolicyRow(policyRow({ policy_id: 'bad' })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => maintenancePolicyRow(policyRow({ scope_json: '{' })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => maintenancePolicyRow(policyRow({
    scope_json: JSON.stringify({ type: 'namespace', namespace: ['team', 1] }),
  })), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => maintenancePolicyRow(policyRow({ scope_json: '' })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => maintenancePolicyRow(policyRow({ policy_json: '{' })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => maintenancePolicyRow(policyRow({
    policy_json: JSON.stringify({
      version: '1', enabled: true, config: { unknown: 1 },
    }),
  })), { icebergCode: 'INVALID_ARGUMENT' });
  assert.throws(() => maintenancePolicyRow(policyRow({ policy_json: null })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(() => maintenancePolicyRow(policyRow({ updated_at_ms: -1 })), {
    icebergCode: 'INVALID_METADATA',
  });
  assert.throws(
    () => maintenancePolicyRow(policyRow({ updated_at_ms: '1.5' })),
    {
    icebergCode: 'INVALID_METADATA',
    },
  );
  assert.throws(
    () => maintenancePolicyRow(policyRow({ updated_at_ms: 1.5 })),
    {
    icebergCode: 'INVALID_METADATA',
    },
  );
  assert.throws(
    () => maintenancePolicyRow(policyRow({ updated_at_ms: null })),
    {
    icebergCode: 'INVALID_METADATA',
    },
  );
  assert.equal(
    maintenancePolicyRow(policyRow({ updated_at_ms: 5n })).updatedAt,
    5,
  );

  for (const options of [
    undefined,
    { pageToken: 1, pageSize: 1 },
    { pageToken: '', pageSize: 0 },
    { pageToken: '', pageSize: 1.5 },
    { pageToken: '', pageSize: 1001 },
    { pageToken: 'not-a-token', pageSize: 1 },
    {
      pageToken: Buffer.from(JSON.stringify(['other', 'cursor']))
        .toString('base64url'),
      pageSize: 1,
    },
  ]) {
    invalid(() => validateMaintenancePolicyPageOptions(options, 'catalog'));
  }
});
