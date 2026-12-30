import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  parseCommitRequirement,
  parseTableUpdate,
} from '../../../dist/catalog/server/rest/commit/parsing.js';

const seeds = [
  { type: 'assert-create' },
  { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': 1 },
  { type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 1 },
  {
    action: 'add-schema',
    schema: { type: 'struct', 'schema-id': 0, fields: [] },
  },
  {
    action: 'add-snapshot',
    snapshot: {
      'snapshot-id': 1,
      'timestamp-ms': 1,
      'manifest-list': 'memory://manifest-list',
    },
  },
  {
    action: 'set-snapshot-ref',
    'ref-name': 'main',
    type: 'branch',
    'snapshot-id': 1,
  },
  { action: 'set-properties', updates: { owner: 'test' } },
];

function generator(seed) {
  let state = seed;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
}

function value(random, depth = 0) {
  const choices = depth >= 4 ? 6 : 9;
  switch (random() % choices) {
    case 0:
      return null;
    case 1:
      return random() % 2 === 0;
    case 2:
      return (random() % 20_000) - 10_000;
    case 3:
      return `value-${random().toString(16)}`;
    case 4:
      return Array.from(
        { length: random() % 5 },
        () => value(random, depth + 1),
      );
    case 5:
      return {};
    case 6:
    case 7:
    case 8: {
      const keys = [
        'type', 'action', 'snapshot-id', 'schema', 'updates', 'fields',
        `field-${random() % 8}`,
      ];
      const count = random() % 5;
      return Object.fromEntries(Array.from({ length: count }, () => {
        const key = keys[random() % keys.length];
        return [key, value(random, depth + 1)];
      }));
    }
    default:
      return undefined;
  }
}

function mutate(input, random) {
  if (input && typeof input === 'object' && !Array.isArray(input)) {
    const copy = structuredClone(input);
    const keys = Object.keys(copy);
    if (keys.length > 0 && random() % 3 !== 0) {
      copy[keys[random() % keys.length]] = value(random);
      return copy;
    }
  }
  return value(random);
}

test('fuzzes REST commit requirement and update parsers', () => {
  const random = generator(0x4d595df4);
  const parsers = [parseCommitRequirement, parseTableUpdate];

  for (let sample = 0; sample < 1_024; sample++) {
    const seed = seeds[random() % seeds.length];
    const input = mutate(seed, random);
    try {
      parsers[sample % parsers.length](input);
    } catch (error) {
      assert.ok(error instanceof Error);
      assert.equal(typeof error.icebergCode, 'string');
    }
  }
});
