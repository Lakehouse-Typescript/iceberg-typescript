import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { appendColumnRange } from '../dist/rows/column-range.js';

const length = 16_384;
const values = Array.from({ length }, (_, index) => index);
const mask = Uint8Array.from(values, (index) => Number(index % 13 === 0));

function appendWithPush(target, source, start, end, excluded) {
  for (let index = start; index < end; index++) {
    if (!excluded?.[index - start]) {
      target.push(source[index]);
    }
  }
}

const sources = [['array', values], ['int32', Int32Array.from(values)]];
const methods = [['push', appendWithPush], ['range', appendColumnRange]];
for (const [kind, source] of sources) {
  for (const [filter, excluded] of [['all', undefined], ['masked', mask]]) {
    const expected = ['start'];
    const actual = ['start'];
    appendWithPush(expected, source, 1, length, excluded);
    appendColumnRange(actual, source, 1, length, excluded);
    assert.deepEqual(actual, expected);
    for (const [method, append] of methods) {
      const times = [];
      for (let run = 0; run < 4; run++) {
        const started = performance.now();
        let count = 0;
        for (let iteration = 0; iteration < 1000; iteration++) {
          const target = ['start'];
          append(target, source, 1, length, excluded);
          count += target.length;
        }
        times.push((performance.now() - started).toFixed(1));
        assert.ok(count > 0);
      }
      console.log(`${kind} ${filter} ${method}: ${times.join(', ')} ms`);
    }
  }
}
