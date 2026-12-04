import assert from 'node:assert/strict';
import test from 'node:test';
import {
  appendAvroRows,
  avroColumnAppenders,
} from '../../dist/avro/container/wire-append.js';
import {
  readInt,
  WireCursor,
} from '../../dist/avro/container/wire-cursor.js';

test('groups adjacent integer columns and preserves other readers', () => {
  const plan = [
    { index: 0, read: readInt },
    { index: 1, read: readInt },
    { index: 2, read: readInt },
    { index: 3, read: (source) => source.int() },
  ];
  const appenders = avroColumnAppenders(plan);
  assert.equal(appenders.length, 2);
  const targets = [[], [], [], []];
  const cursor = new WireCursor(Buffer.from([2, 4, 6, 8]));
  for (const append of appenders) {
    append(cursor, targets);
  }
  assert.deepEqual(targets, [[1], [2], [3], [4]]);
});

test('appends selected rows and consumes excluded values in both paths', () => {
  const plan = [{ index: 0, read: readInt }];
  const skipped = [{ read: readInt }];
  const excluded = Uint8Array.of(1, 0);
  const appenders = [(source, targets) => {
    targets[0].push(readInt(source));
  }];

  const fastTargets = [[]];
  appendAvroRows(
    new WireCursor(Buffer.from([2, 4])),
    { plan, skipped, appenders },
    fastTargets,
    2,
    excluded,
  );
  assert.deepEqual(fastTargets, [[2]]);

  const plannedTargets = [[]];
  appendAvroRows(
    new WireCursor(Buffer.from([2, 4])),
    { plan, skipped, appenders: undefined },
    plannedTargets,
    2,
    excluded,
  );
  assert.deepEqual(plannedTargets, [[2]]);
});
