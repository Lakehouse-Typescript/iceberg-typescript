export function createCatalogFixture({
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
}, {
  namespace = 'demo',
  name = 'table',
  formatVersion = 3,
  location = 's3://iceberg/table',
  fields = [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'name', type: 'string', required: false },
  ],
} = {}) {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields,
  };
  const tablePath = '/v1/namespaces/' + namespace + '/tables/' + name;
  const metadata = createMetadata(location, schema, { formatVersion });
  let version = 1;

  return async (request) => {
    const { pathname, searchParams } = new URL(request.url);
    const json = (body) =>
      new Response(stringifyIcebergJson(body), {
        headers: { 'content-type': 'application/json' },
      });
    if (pathname === '/v1/config') {
      return json({});
    }
    if (pathname !== tablePath) {
      return new Response(null, { status: 404 });
    }

    if (request.method === 'POST') {
      const changes = parseIcebergJson(await request.text());
      for (const update of changes.updates) {
        if (update.action === 'add-snapshot') {
          metadata.snapshots.push(update.snapshot);
          metadata['last-sequence-number'] = update.snapshot['sequence-number'];
          metadata['next-row-id'] += BigInt(update.snapshot['added-rows']);
        } else if (update.action === 'set-snapshot-ref') {
          metadata['current-snapshot-id'] = update['snapshot-id'];
          metadata.refs[update['ref-name']] = {
            type: update.type,
            'snapshot-id': update['snapshot-id'],
          };
        } else {
          throw new Error('Unexpected catalog update ' + update.action);
        }
      }
      version++;
    } else if (request.method === 'GET' && searchParams.has('snapshots')) {
      return Response.json(
        {
          error: {
            type: 'BadRequestException',
            message: 'Unexpected snapshots parameter',
          },
        },
        { status: 400 },
      );
    } else if (request.method !== 'GET') {
      return new Response(null, { status: 405 });
    }
    return json({
      metadata,
      'metadata-location':
        location + '/metadata/v' + version + '.metadata.json',
    });
  };
}
