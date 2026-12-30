import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgreSQLRestAuthorizationAuditStore } from
  '../../../dist/catalog/sql/postgres/authorization/audit.js';

function database() {
  const calls = [];
  const events = [];
  const query = async (sql, values = []) => {
    calls.push({ sql, values });
    if (sql.startsWith('INSERT INTO iceberg_rest_authorization_audit')) {
      if (events.some((event) => event.event_id === values[0])) {
        throw Object.assign(new Error('duplicate audit ID'), { code: '23505' });
      }
      events.push({
        event_id: values[0],
        catalog_id: values[1],
        occurred_at_ms: values[2],
        principal_id: values[3],
        action: values[4],
        outcome: values[5],
        event_json: values[6],
      });
      return { rows: [], rowCount: 1 };
    }
    if (sql.startsWith('SELECT event_id, catalog_id')) {
      let selected = events.filter((event) => event.catalog_id === values[0]);
      for (const column of ['principal_id', 'action', 'outcome']) {
        const match = new RegExp(column + ' = \\$(\\d+)').exec(sql);
        if (match) {
          selected = selected.filter(
            (event) => event[column] === values[Number(match[1]) - 1],
          );
        }
      }
      const cursorPattern = new RegExp(
        '\\(occurred_at_ms < \\$(\\d+) OR ' +
          '\\(occurred_at_ms = \\$(\\d+) AND event_id < \\$(\\d+)\\)\\)',
      );
      const cursor = cursorPattern.exec(sql);
      if (cursor) {
        const time = Number(values[Number(cursor[1]) - 1]);
        const id = values[Number(cursor[3]) - 1];
        selected = selected.filter((event) =>
          Number(event.occurred_at_ms) < time || (
            Number(event.occurred_at_ms) === time && event.event_id < id
          )
        );
      }
      selected.sort((left, right) =>
        Number(right.occurred_at_ms) - Number(left.occurred_at_ms) ||
        right.event_id.localeCompare(left.event_id)
      );
      return {
        rows: selected.slice(0, Number(values.at(-1))),
        rowCount: selected.length,
      };
    }
    return { rows: [], rowCount: 1 };
  };
  const pool = {
    calls,
    events,
    query,
    async connect() {
      return { query, release() {} };
    },
  };
  return pool;
}

const catalogId = 'main';
const event = (id, occurredAt, principalId, action, outcome) => ({
  id,
  occurredAt,
  catalogId,
  principal: { id: principalId, roles: ['analyst'] },
  action,
  resources: [{ type: 'catalog' }],
  outcome,
});
const events = [
  event('11111111-1111-4111-8111-111111111111', 1000, 'user:1',
    'table.read', 'allowed'),
  event('22222222-2222-4222-8222-222222222222', 2000, 'user:2',
    'table.delete', 'denied'),
  event('33333333-3333-4333-8333-333333333333', 3000, 'user:1',
    'catalog.read', 'error'),
];

test('creates the audit table and indexes, then records normalized events',
  async () => {
    const pool = database();
    const store = await PostgreSQLRestAuthorizationAuditStore.open(pool);
    assert.ok(pool.calls.some(({ sql }) =>
      sql.includes('pg_advisory_xact_lock')
    ));
    assert.equal(pool.calls.filter(({ sql }) =>
      sql.startsWith('CREATE INDEX IF NOT EXISTS')
    ).length, 3);

    await store.record(events[0]);
    assert.equal(pool.events.length, 1);
    assert.equal(pool.events[0].principal_id, 'user:1');
    assert.equal(JSON.parse(pool.events[0].event_json).principal.roles[0],
      'analyst');
    const scopedEvent = {
      ...event('44444444-4444-4444-8444-444444444444', 4000, 'user:4',
        'table.read', 'allowed'),
      projectId: 'project-1',
      warehouseId: 'warehouse-1',
      principal: { id: 'user:4' },
      resources: [
        { type: 'catalog' },
        { type: 'namespace', namespace: ['analytics'] },
        {
          type: 'table',
          identifier: { namespace: ['analytics'], name: 'orders' },
        },
        {
          type: 'view',
          identifier: { namespace: ['analytics'], name: 'recent_orders' },
        },
        {
          type: 'function',
          identifier: { namespace: ['analytics'], name: 'active_users' },
        },
      ],
    };
    await store.record(scopedEvent);
    const scopedJson = JSON.parse(pool.events.at(-1).event_json);
    assert.equal(scopedJson.projectId, 'project-1');
    assert.equal(scopedJson.warehouseId, 'warehouse-1');
    assert.deepEqual(scopedJson.resources, scopedEvent.resources);
    await assert.rejects(store.record(events[0]), {
      icebergCode: 'CATALOG_ALREADY_EXISTS',
    });
    await assert.rejects(store.record({ ...events[0], id: 'invalid' }), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  });

test('filters and pages events with a stable descending cursor', async () => {
  const pool = database();
  const store = await PostgreSQLRestAuthorizationAuditStore.open(pool);
  for (const value of events) {
    await store.record(value);
  }

  const first = await store.list({
    catalogId,
    pageToken: '',
    pageSize: 1,
  });
  assert.deepEqual(first.events, [events[2]]);
  assert.ok(first.nextPageToken);
  const second = await store.list({
    catalogId,
    pageToken: first.nextPageToken,
    pageSize: 1,
  });
  assert.deepEqual(second.events, [events[1]]);
  const filtered = await store.list({
    catalogId,
    principalId: 'user:1',
    action: 'table.read',
    outcome: 'allowed',
    pageToken: '',
    pageSize: 10,
  });
  assert.deepEqual(filtered.events, [events[0]]);

  const select = pool.calls.filter(({ sql }) =>
    sql.startsWith('SELECT event_id, catalog_id')
  );
  assert.match(select[1].sql, /occurred_at_ms < \$2/);
  assert.deepEqual(select[2].values.slice(0, 4), [
    catalogId, 'user:1', 'table.read', 'allowed',
  ]);
});

test('rejects invalid filters and malformed persisted audit rows', async () => {
  const pool = database();
  const store = await PostgreSQLRestAuthorizationAuditStore.open(pool);
  for (const input of [
    { catalogId: '', pageToken: '', pageSize: 1 },
    { catalogId, pageToken: '', pageSize: 0 },
    { catalogId, pageToken: '', pageSize: 1001 },
    { catalogId, pageToken: '', pageSize: 1, principalId: ' ' },
    { catalogId, pageToken: '', pageSize: 1, action: 'a'.repeat(256) },
    { catalogId, pageToken: 1, pageSize: 1 },
    { catalogId, pageToken: '', pageSize: 1, outcome: 'unknown' },
  ]) {
    await assert.rejects(store.list(input), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }

  const invalidCursorToken = (cursor) => Buffer.from(JSON.stringify([
    JSON.stringify([catalogId, null, null, null]), cursor,
  ])).toString('base64url');
  for (const cursor of ['{', JSON.stringify([1, 'invalid'])]) {
    await assert.rejects(store.list({
      catalogId,
      pageToken: invalidCursorToken(cursor),
      pageSize: 1,
    }), { icebergCode: 'INVALID_ARGUMENT' });
  }

  const validEvent = event(
    '55555555-5555-4555-8555-555555555555', 5000, 'user:5',
    'table.read', 'allowed',
  );
  for (const invalidEvent of [
    null,
    { ...validEvent, id: 'invalid' },
    { ...validEvent, occurredAt: -1 },
    { ...validEvent, projectId: 1 },
    { ...validEvent, warehouseId: ' ' },
    { ...validEvent, action: ' ' },
    { ...validEvent, action: 'a'.repeat(256) },
    { ...validEvent, outcome: 'unknown' },
    { ...validEvent, principal: null },
    { ...validEvent, principal: { id: ' ' } },
    { ...validEvent, principal: { id: 'user:5', roles: 'analyst' } },
    { ...validEvent, principal: { id: 'user:5', roles: [' '] } },
    { ...validEvent, resources: 'catalog' },
    { ...validEvent, resources: Array(257).fill({ type: 'catalog' }) },
    { ...validEvent, resources: [null] },
    {
      ...validEvent,
      resources: [{ type: 'namespace', namespace: 'analytics' }],
    },
    { ...validEvent, resources: [{ type: 'table', identifier: null }] },
    { ...validEvent, resources: [{ type: 'unknown' }] },
  ]) {
    await assert.rejects(store.record(invalidEvent), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }

  await store.record(events[0]);
  const stored = pool.events[0];
  stored.event_json = '{';
  await assert.rejects(
    store.list({ catalogId, pageToken: '', pageSize: 10 }),
    { icebergCode: 'INTERNAL_ERROR' },
  );
  stored.event_json = JSON.stringify({});
  await assert.rejects(
    store.list({ catalogId, pageToken: '', pageSize: 10 }),
    { icebergCode: 'INTERNAL_ERROR' },
  );
  stored.event_json = JSON.stringify(events[0]);
  stored.occurred_at_ms = 'not-a-timestamp';
  await assert.rejects(
    store.list({ catalogId, pageToken: '', pageSize: 10 }),
    { icebergCode: 'INTERNAL_ERROR' },
  );
  stored.occurred_at_ms = '1000';
  stored.action = 'tampered';
  await assert.rejects(
    store.list({ catalogId, pageToken: '', pageSize: 10 }),
    { icebergCode: 'INTERNAL_ERROR' },
  );
});
