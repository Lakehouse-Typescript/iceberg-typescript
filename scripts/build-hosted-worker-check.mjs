import { build } from 'esbuild';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const outfile = process.argv[2];
if (!outfile) {throw new Error('Pass an output path for the Worker bundle');}
const workerBundle = process.env.ICEBERG_WORKER_BUNDLE ??
  fileURLToPath(new URL('../dist/worker/bundle.js', import.meta.url));

await build({
  entryPoints: [
    fileURLToPath(new URL('../test/web/hosted-worker.mjs', import.meta.url)),
  ],
  outfile,
  bundle: true,
  format: 'esm',
  platform: 'browser',
  conditions: ['workerd', 'worker'],
  plugins: [{
    name: 'worker-bundle',
    setup(build) {
      const filter = /^\.\.\/\.\.\/dist\/worker\/bundle\.js$/;
      build.onResolve({ filter }, () => ({
        path: resolve(workerBundle),
      }));
    },
  }],
});
