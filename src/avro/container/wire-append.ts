import type { RecordRead } from './wire-read.js';
import { readInt } from './wire-cursor.js';
import type { WireCursor } from './wire-cursor.js';
import { requiredValue } from '../../required-value.js';

export type AvroColumnAppender =
  (source: WireCursor, targets: readonly unknown[][]) => void;

function columnTarget(targets: readonly unknown[][], index: number): unknown[] {
  return requiredValue(
    targets[index],
    'Avro target column at projection index ' + index,
  );
}

export function avroColumnAppenders(
  plan: readonly RecordRead[],
): AvroColumnAppender[] {
  const appenders: AvroColumnAppender[] = [];
  for (let field = 0;;) {
    const entry = plan[field++];
    if (!entry) {
      break;
    }
    const { index, read } = entry;
    if (read === readInt && index !== undefined) {
      const indexes = [index];
      for (
        let next = plan[field];
        next?.read === readInt && next.index !== undefined;
        next = plan[++field]
      ) {
        indexes.push(next.index);
      }
      appenders.push((source, targets) => {
        for (const index of indexes) {
          columnTarget(targets, index).push(source.int());
        }
      });
    } else {
      appenders.push((source, targets) => {
        const value = read(source);
        if (index !== undefined) {
          columnTarget(targets, index).push(value);
        }
      });
    }
  }
  return appenders;
}

export function appendAvroRows(
  cursor: WireCursor,
  readers: {
    plan: readonly RecordRead[];
    skipped: readonly RecordRead[];
    appenders: readonly AvroColumnAppender[] | undefined;
  },
  targets: readonly unknown[][],
  count: number,
  excluded?: Uint8Array,
): void {
  const { plan, skipped, appenders } = readers;
  if (appenders) {
    for (let row = 0; row < count; row++) {
      if (excluded?.[row]) {
        for (const { read } of skipped) {
          read(cursor);
        }
      } else {
        for (const append of appenders) {
          append(cursor, targets);
        }
      }
    }
  } else {
    for (let row = 0; row < count; row++) {
      for (const { index, read } of excluded?.[row] ? skipped : plan) {
        const value = read(cursor);
        if (index !== undefined) {
          columnTarget(targets, index).push(value);
        }
      }
    }
  }
}
