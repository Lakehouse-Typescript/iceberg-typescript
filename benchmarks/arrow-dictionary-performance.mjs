import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { Field } from 'apache-arrow/schema';
import { Dictionary, Int32, Utf8 } from 'apache-arrow/type';
import { Vector } from 'apache-arrow/vector';
import { valueHash } from './performance-data.mjs';

const { values } = parseArgs({ options: {
  build: { type: 'string', default: 'dist' },
  'compare-build': { type: 'string' },
  rows: { type: 'string', default: '100000' },
  runs: { type: 'string', default: '5' },
  iterations: { type: 'string', default: '1' },
  shape: { type: 'string', default: 'all' },
} });

function positive(name) {
  const value = Number(values[name]);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`--${name} must be a positive integer`);
  }
  return value;
}
const rows = positive('rows');
const runs = positive('runs');
const iterations = positive('iterations');
const shapes = ['high', 'low', 'unicode', 'surrogates'];
if (values.shape !== 'all' && !shapes.includes(values.shape)) {
  throw new Error('--shape must be all, high, low, unicode, or surrogates');
}

async function loadBuild(path) {
  const base = pathToFileURL(resolve(path) + '/');
  const [arrow, packed] = await Promise.all([
    import(new URL('arrow/data.js', base)),
    import(new URL('rows/packed-utf8.js', base)),
  ]);
  return { path, ...arrow, ...packed };
}
const paths = [
  values.build, ...(values['compare-build'] ? [values['compare-build']] : []),
];
const builds = await Promise.all(paths.map(loadBuild));
const field = new Field('text', new Dictionary(new Utf8(), new Int32()), true);
const results = [];

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.ceil(sorted.length / 2) - 1];
}
function consume(vector) {
  let hash = 0x811c9dc5;
  for (let row = 0; row < rows; row++) {
    hash = Math.imul(hash ^ valueHash(vector.get(row)), 0x01000193);
  }
  return hash;
}

for (const shape of values.shape === 'all' ? shapes : [values.shape]) {
  const strings = Array.from({ length: rows }, (_, index) => {
    if (index % 11 === 0) {return null;}
    if (shape === 'low') {return `service-${index % 8}`;}
    if (shape === 'unicode') {
      return ['', 'é', 'e\u0301', '🍋花束'][index % 4] + index % 127;
    }
    if (shape === 'surrogates') {
      return ['\ud800', '\udfff', '🍋', ''][index % 4];
    }
    return `/api/v1/items/${index}`;
  });
  const expected = strings.map((value) =>
    value === null ? null : Buffer.from(value).toString());
  const packed = builds[0].packUtf8(strings, 'text');
  for (const [input, data] of Object.entries({ array: strings,
    packed: { spans: [{ packed, start: 0, end: rows }], length: rows } })) {
    const samples = new Map(builds.map((build) => [build, []]));
    for (let run = -1; run < runs; run++) {
      for (const build of run % 2 ? [...builds].reverse() : builds) {
        const cpu = process.cpuUsage();
        const started = performance.now();
        let vector;
        for (let index = 0; index < iterations; index++) {
          vector = new Vector([build.arrowData(field, data)]);
        }
        const constructed = performance.now();
        const hash = consume(vector);
        const consumed = performance.now();
        const used = process.cpuUsage(cpu);
        if (run < 0) {
          for (let row = 0; row < rows; row++) {
            assert.equal(vector.get(row), expected[row]);
          }
        } else {
          samples.get(build).push({
            constructionMs: (constructed - started) / iterations,
            consumeMs: consumed - constructed,
            cpuMs: (used.user + used.system) / 1000, hash,
          });
        }
      }
    }
    let expectedHash;
    for (const [build, measurements] of samples) {
      expectedHash ??= measurements[0].hash;
      for (const measurement of measurements) {
        assert.equal(measurement.hash, expectedHash);
      }
      results.push({ shape, input, build: build.path,
        constructionMs: median(measurements.map((item) => item.constructionMs)),
        consumeMs: median(measurements.map((item) => item.consumeMs)),
        cpuMs: median(measurements.map((item) => item.cpuMs)) });
    }
  }
}
console.log(JSON.stringify({ rows, runs, iterations, results,
  peakRssKiB: process.resourceUsage().maxRSS }, null, 2));
