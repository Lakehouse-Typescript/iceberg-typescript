import assert from 'node:assert/strict';
import test from 'node:test';
import {
  maxPageSize,
  page,
  pageRequest,
} from '../../../dist/catalog/server/rest/transport/page.js';

const url = (query = '') => new URL(`https://catalog.invalid/${query}`);

test('parses catalog page requests and slices both first and final pages', () => {
  assert.equal(pageRequest(url(), 2), undefined);
  assert.deepEqual(pageRequest(url('?pageSize=2&pageToken='), 3), {
    pageToken: '',
    pageSize: 2,
  });
  assert.deepEqual(pageRequest(
    url(`?pageSize=${maxPageSize}&pageToken=0`), 3,
  ), {
    pageToken: '0',
    pageSize: maxPageSize,
  });

  const values = ['one', 'two', 'three'];
  assert.deepEqual(page(values, url(), 2), {
    values,
    nextPageToken: null,
  });
  assert.deepEqual(page(values, url('?pageSize=2&pageToken='), 1), {
    values: ['one', 'two'],
    nextPageToken: '2',
  });
  assert.deepEqual(page(values, url('?pageSize=2&pageToken=2'), 1), {
    values: ['three'],
    nextPageToken: null,
  });
  assert.deepEqual(page(values, url('?pageToken=3'), 1), {
    values: [],
    nextPageToken: null,
  });
});

test('rejects invalid catalog page sizes and offsets', () => {
  for (const pageSize of [0, 1.5, maxPageSize + 1]) {
    assert.throws(() => pageRequest(url(`?pageSize=${pageSize}`), 3), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  assert.throws(() => pageRequest(url(), 0), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  for (const pageToken of ['bad', '4', '9007199254740992']) {
    assert.throws(
      () => page(
        ['one', 'two', 'three'], url(`?pageToken=${pageToken}`), 2,
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
});
