import {
  createMetadata,
  createR2BindingFileIO,
  parseIcebergJson,
  RestCatalog,
  stringifyIcebergJson,
} from '../../dist/worker/bundle.js';
import { createCatalogFixture } from './catalog.mjs';

async function cleanup(bucket, prefix) {
  let deleted = 0;
  for (let page = 0; page < 100; page++) {
    const { objects } = await bucket.list({ prefix, limit: 1000 });
    if (objects.length === 0) {return deleted;}
    const keys = objects.map(({ key }) => key);
    await bucket.delete(keys);
    deleted += keys.length;
  }
  throw new Error('Sandbox cleanup exceeded its page limit');
}

export default {
  async fetch(request, env) {
    const authorization = request.headers.get('authorization');
    if (!env.TEST_TOKEN || authorization !== 'Bearer ' + env.TEST_TOKEN) {
      return new Response(null, { status: 401 });
    }
    const run = request.headers.get('x-interop-run');
    if (!run || !/^[a-f0-9]{32}$/.test(run)) {
      return new Response(null, { status: 400 });
    }
    const path = new URL(request.url).pathname;
    const prefix = `interop/${run}/`;
    if (request.method !== 'POST') {return new Response(null, { status: 405 });}
    if (path === '/cleanup') {
      return Response.json({ deleted: await cleanup(env.DATA, prefix) });
    }
    if (path !== '/run') {return new Response(null, { status: 404 });}

    try {
      const io = createR2BindingFileIO(env.DATA, 's3://iceberg/');
      const probe = 's3://iceberg/' + prefix + 'probe';
      await io.write(probe, Uint8Array.of(1, 2, 3, 4));
      const range = [...await io.readRange(probe, 1n, 2)];
      if (String(range) !== '2,3' || await io.size(probe) !== 4n) {
        throw new Error('R2 range or size mismatch');
      }

      const fixture = createCatalogFixture(
        { createMetadata, parseIcebergJson, stringifyIcebergJson },
        { location: 's3://iceberg/' + prefix + 'table' },
      );
      const catalog = await RestCatalog.connect('https://catalog.example/', {
        fetch: (url, init) => fixture(new Request(url, init)),
        fileIO: () => io,
      });
      const id = { namespace: ['demo'], name: 'table' };
      await catalog.append(id, [{ id: 9_007_199_254_740_993n, name: '雪' }]);
      const table = await catalog.openTable(id);
      const rows = await Array.fromAsync(table.scan());
      if (rows.length !== 1 || rows[0].id !== 9_007_199_254_740_993n ||
        rows[0].name !== '雪') {
        throw new Error('Iceberg scan mismatch');
      }
      return Response.json({
        count: rows.length, id: String(rows[0].id), name: rows[0].name, range,
      });
    } finally {
      await cleanup(env.DATA, prefix);
    }
  },
};
