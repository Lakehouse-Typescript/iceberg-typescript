import type { LongLike } from '../../../metadata/types.js';

export interface SqlRepresentation {
  type: 'sql';
  dialect: string;
  sql: string;
}

export interface VersionSelection {
  versionId?: number;
  asOf?: LongLike | Date;
}

export function versionAtOrBefore<Entry extends { 'timestamp-ms': LongLike }>(
  history: readonly Entry[],
  timestamp: bigint,
): Entry | undefined {
  let latest: Entry | undefined;
  for (const entry of history) {
    const time = entry['timestamp-ms'];
    if (time <= timestamp && (latest === undefined ||
        time > latest['timestamp-ms'])) {
      latest = entry;
    }
  }
  return latest;
}
