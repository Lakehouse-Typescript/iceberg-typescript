import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  derivedValueSummary,
  manifestPartitionSummaries,
  partitionSummary,
  valueSummary,
} from '../../dist/metrics/summary.js';
import {
  parseMetricsMode,
  truncateBound,
} from '../../dist/metrics/truncation.js';

test('summaries retain bytes and handle spatial and unbounded types', () => {
  const bytes = Uint8Array.of(1, 2, 3);
  const binary = valueSummary('binary', true);
  binary.add(bytes);
  const binaryBounds = binary.finish();
  assert.deepEqual(binaryBounds.lower, bytes);
  assert.notEqual(binaryBounds.lower, bytes);

  const geometry = valueSummary('geometry', true);
  assert.equal(geometry.merge({
    nulls: 0n,
    nans: 0n,
    lower: null,
    upper: null,
  }), false);
  assert.deepEqual(geometry.finish(), {
    nulls: 0n,
    nans: 0n,
    lower: null,
    upper: null,
  });

  const geography = valueSummary('geography', true);
  assert.equal(geography.merge({
    nulls: 0n,
    nans: 0n,
    lower: null,
    upper: null,
  }), false);
  assert.equal(geography.finish().lower, null);

  assert.deepEqual(partitionSummary('geometry', [null]), {
    containsNull: true,
    containsNaN: null,
    lowerBound: null,
    upperBound: null,
  });
  assert.equal(partitionSummary('int', [1]).containsNaN, null);
  assert.equal(partitionSummary('double', [Number.NaN]).containsNaN, true);
});

test('legacy UUID partition summaries reject ambiguous bounds', () => {
  const types = new Map([['id', 'uuid']]);
  const first = '00000000-0000-0000-0000-000000000001';
  const second = '00000000-0000-0000-0000-000000000002';
  const file = (id) => ({ partition: { id } });

  assert.equal(
    manifestPartitionSummaries(3, types, [file(first), file(second)]),
    null,
  );
  assert.notEqual(manifestPartitionSummaries(3, types, [file(first)]), null);
  assert.notEqual(
    manifestPartitionSummaries(4, types, [file(first), file(second)]),
    null,
  );
});

test('derived summaries select variant, scalar, and spatial bounds', () => {
  assert.equal(derivedValueSummary('variant').finish().lower, null);
  assert.equal(derivedValueSummary('int').finish().lower, null);
  assert.equal(derivedValueSummary('geometry').finish().lower, null);
  assert.equal(derivedValueSummary('unknown').finish().lower, null);
});

test('parses modes and truncates binary and UTF-8 bounds', () => {
  const fallback = { truncate: 4 };
  assert.equal(parseMetricsMode('counts', fallback), 'counts');
  assert.deepEqual(parseMetricsMode('truncate(3)', fallback), { truncate: 3 });
  assert.equal(parseMetricsMode('truncate(0)', fallback), fallback);
  assert.equal(parseMetricsMode('truncate(2147483648)', fallback), fallback);
  assert.equal(parseMetricsMode('other', fallback), fallback);

  assert.equal(truncateBound('binary', null, { truncate: 1 }, false), null);
  assert.deepEqual(
    truncateBound('binary', Uint8Array.of(2, 3), { truncate: 1 }, false),
    Uint8Array.of(2),
  );
  assert.deepEqual(
    truncateBound('binary', Uint8Array.of(2, 3), { truncate: 1 }, true),
    Uint8Array.of(3),
  );
  assert.equal(
    truncateBound('binary', Uint8Array.of(255, 255), { truncate: 1 }, true),
    null,
  );
  const multibyte = Buffer.from('🍎');
  assert.equal(
    truncateBound('string', multibyte, { truncate: 1 }, true),
    multibyte,
  );
  assert.equal(
    truncateBound('string', Buffer.from('ab'), { truncate: 1 }, false)
      .toString(),
    'a',
  );
  assert.equal(
    truncateBound('string', Buffer.from('ab'), { truncate: 1 }, true)
      .toString(),
    'b',
  );
  assert.equal(
    truncateBound('string', Buffer.from('\uD7FFx'), { truncate: 1 }, true)
      .toString(),
    '\uE000',
  );
  assert.equal(
    truncateBound(
      'string',
      Buffer.from('\u{10FFFF}x'),
      { truncate: 1 },
      true,
    ),
    null,
  );
  const shortString = Buffer.from('a');
  assert.equal(
    truncateBound('string', shortString, { truncate: 2 }, true),
    shortString,
  );
});
