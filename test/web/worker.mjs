import { createR2BindingFileIO } from './root.js';
import * as fixtureCodecs from './iceberg.mjs';
import { createCatalogFixture } from './catalog.mjs';
import { exerciseLimits, exerciseNativeV4, exerciseTable }
  from './workflow.mjs';

export default {
  async fetch(request, env) {
    const params = new URL(request.url).searchParams;
    const native = params.has('native-v4');
    const handleCatalog = createCatalogFixture(fixtureCodecs, native
      ? {
          name: 'native-v4',
          formatVersion: 4,
          location: 's3://iceberg/native-v4',
        }
      : undefined);
    let r2Requests = 0;
    const bucket = Object.fromEntries(
      ['head', 'get', 'put', 'delete'].map((method) => [
        method,
        (...args) => {
          r2Requests++;
          return env.DATA[method](...args);
        },
      ]),
    );
    const io = createR2BindingFileIO(bucket, 's3://iceberg/');
    const catalogFetch = (url, init) => handleCatalog(new Request(url, init));
    const rows = Number(params.get('rows'));
    const origin = 'https://catalog.example/';
    let result;
    if (rows > 0) {
      result = await exerciseLimits(
        origin, io, catalogFetch, rows, Number(params.get('fileRows')),
      );
    } else if (native) {
      result = await exerciseNativeV4(origin, io, catalogFetch);
    } else {
      result = await exerciseTable(origin, io, catalogFetch);
    }
    return Response.json(rows > 0 ? { ...result, r2Requests } : result);
  },
};
