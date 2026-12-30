import assert from 'node:assert/strict';
import test from 'node:test';
import { IcebergError } from '../../../dist/errors.js';
import {
  authorizeListing,
  filterListingByAuthorization,
} from '../../../dist/catalog/server/rest/transport/list-filter.js';

test('filters denied catalog listings when configured', async () => {
  const request = new Request('https://catalog.example/v1/namespaces');
  const resource = { namespace: ['analytics'] };
  const state = { value: '' };
  const denied = {
    options: {
      filterUnauthorizedListings: true,
      authorize: async () => false,
    },
  };
  assert.equal(
    await authorizeListing(denied, request, state, 'listTables', resource),
    false,
  );
  assert.equal(state.value, 'listTables');

  await assert.rejects(
    authorizeListing({
      options: { authorize: async () => false },
    }, request, { value: '' }, 'listTables', resource),
    { icebergCode: 'ACCESS_DENIED' },
  );
});

test('omits denied items and treats access-denied errors as filtered results',
  async () => {
    const request = new Request('https://catalog.example/v1/tables');
    const items = [{ name: 'visible' }, { name: 'hidden' }];
    const context = {
      options: {
        authorize: async ({ identifier }) => {
          if (identifier.name === 'hidden') {
            throw new IcebergError('ACCESS_DENIED', 'hidden table');
          }
          return true;
        },
      },
    };
    const visible = await filterListingByAuthorization(
      context,
      request,
      { value: '' },
      'listTables',
      items,
      (item) => ({ identifier: item }),
    );
    assert.deepEqual(visible, [items[0]]);
  },
);
