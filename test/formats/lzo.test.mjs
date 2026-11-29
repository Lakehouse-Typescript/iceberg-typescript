import assert from 'node:assert/strict';
import test from 'node:test';
import { lzoBlock } from '../../dist/compression/lzo.js';
import { orcDecompress } from '../../dist/orc/wire.js';

const end = Buffer.from([17, 0, 0]);

test(
  'ORC LZO decodes short matches, trailing literals and extended overlapping matches',
  () => {
    const block = Buffer.from([
      18,
      97,
      65,
      0,
      98,
      0,
      0,
      32,
      0,
      2,
      0,
      0,
      ...end,
    ]);
    assert.deepEqual(
      lzoBlock(block, 297),
      Buffer.from('aaaabbb' + 'b'.repeat(290)),
    );
    assert.deepEqual(lzoBlock(end, 0), Buffer.alloc(0));
  },
);

test(
  'ORC LZO decodes long literals and matches at distances above 16 KiB',
  () => {
    const literals = Buffer.from(
      Array.from({ length: 16_594 }, (_, i) => i % 251),
    );
    const start = Buffer.from([0, ...Array(65).fill(0), 1]);
    const block = Buffer.concat([
      start,
      literals,
      Buffer.from([17, 0, 2]),
      end,
    ]);
    const expected = Buffer.concat([literals, literals.subarray(82, 85)]);
    assert.deepEqual(lzoBlock(block, expected.length), expected);
  },
);

test(
  'ORC LZO handles stored chunks and independently compressed streams',
  () => {
    const block = Buffer.from([18, 97, 64, 0, ...end]);
    const input = Buffer.from([
      3,
      0,
      0,
      33,
      (2 * block.length) << 1,
      0,
      0,
      ...block,
      ...block,
    ]);
    assert.equal(orcDecompress(input, 3, 16).toString(), '!aaaaaaaa');
  },
);

test(
  'ORC LZO validates source bounds, match distances and decoded block limits',
  () => {
    assert.throws(
      () => lzoBlock(Buffer.from([18, 97, 64]), 16),
      /Truncated LZO block/,
    );
    assert.throws(
      () => lzoBlock(Buffer.from([20, 97]), 16),
      /Truncated LZO literals/,
    );
    assert.throws(
      () => lzoBlock(Buffer.from([18, 97, 64, 1, ...end]), 16),
      /Invalid LZO match distance/,
    );
    assert.throws(
      () => lzoBlock(Buffer.from([18, 97, 32, 0, 2, 0, 0, ...end]), 16),
      /decoded size limit/,
    );
  },
);
