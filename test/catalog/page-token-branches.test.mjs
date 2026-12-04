import assert from 'node:assert/strict';
import { test } from 'node:test';
import { catalogPage, decodeCatalogPageToken } from
  '../../dist/catalog/sql/pagination/page-token.js';

test('does not encode a cursor for an undefined final page value', () => {
  const page = catalogPage([undefined, 'later'], 1, 'scope', String);
  assert.deepEqual(page, {
    values: [undefined],
    nextPageToken: null,
  });
});

test('rejects decodable page tokens with noncanonical base64url padding bits',
  () => {
    const encoded = Buffer.from(JSON.stringify(['scope', 'x']))
      .toString('base64url');
    const alphabet =
      'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
    const last = alphabet.indexOf(encoded.at(-1));
    const noncanonical = encoded.slice(0, -1) +
      alphabet[(last & ~3) | ((last + 1) & 3)];

    assert.throws(
      () => decodeCatalogPageToken(noncanonical, 'scope'),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  },
);
