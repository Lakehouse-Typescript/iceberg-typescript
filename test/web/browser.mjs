import { createHttpFileIO } from './root.js';
import { exerciseLimits, exerciseNativeV4, exerciseTable }
  from './workflow.mjs';

const params = new URL(location.href).searchParams;
const origin = params.get('storage');
const io = createHttpFileIO({
  writable: true,
  resolve(file) {
    const prefix = 's3://iceberg/';
    if (!file.startsWith(prefix)) {
      throw new Error('Unexpected file location');
    }
    return new URL(
      '/objects/' +
        file.slice(prefix.length).split('/').map(encodeURIComponent).join('/'),
      origin,
    );
  },
});
const violations = [];
addEventListener('securitypolicyviolation', (event) =>
  violations.push(event.violatedDirective),
);
const rows = Number(params.get('rows'));
let scenario;
if (rows > 0) {
  scenario = exerciseLimits(
    origin, io, undefined, rows, Number(params.get('fileRows')),
  );
} else if (params.has('native-v4')) {
  scenario = exerciseNativeV4(origin, io);
} else {
  scenario = exerciseTable(origin, io);
}
globalThis.icebergResult = scenario.then((result) => ({
  ...result,
  violations,
}));
