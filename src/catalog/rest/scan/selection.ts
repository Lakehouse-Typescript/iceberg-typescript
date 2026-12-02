import { catalogError } from '../../errors.js';
import { hasLegacySpecs } from '../../../manifests/legacy-specs.js';
import {
  hasAvroRowIdAllocations,
} from '../../../scan/planning/verify-row-ids.js';
import type { Snapshot } from '../../../metadata/index.js';
import type { RestTableResponse } from '../types.js';
import type {
  RestAppendRange,
  RestIncrementalAppendOptions,
} from './types.js';

const incrementalStartConvention =
  'rest-scan-planning.start-snapshot-inclusive';

export function serverStartConvention(
  options: RestIncrementalAppendOptions,
  tableConfig: Readonly<Record<string, string>>,
  properties: Readonly<Record<string, string>>,
): 'exclusive' | 'inclusive' {
  if (options.serverStart !== undefined) {
    return options.serverStart;
  }
  return (
    tableConfig[incrementalStartConvention] ??
      properties[incrementalStartConvention]
  ) === 'true'
    ? 'inclusive'
    : 'exclusive';
}

export function hasVerifiableManifests(snapshot: Snapshot): boolean {
  return snapshot['root-manifest'] !== undefined ||
    hasAvroRowIdAllocations(snapshot);
}

export function supportsSnapshotPlanning(
  table: RestTableResponse,
  snapshot: Snapshot,
): boolean {
  return (
    snapshot['root-manifest'] === undefined ||
    table.config['scan-planning-v4-column-files'] === 'true'
  );
}

export function prefersServerSnapshotPlanning(
  table: RestTableResponse,
  snapshot: Snapshot,
): boolean {
  return (
    !hasLegacySpecs(table.metadata) &&
    supportsSnapshotPlanning(table, snapshot)
  );
}

export function appendScanRange(
  snapshots: readonly Snapshot[],
  serverStart = 'exclusive',
): RestAppendRange | undefined {
  if (serverStart !== 'exclusive' && serverStart !== 'inclusive') {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Invalid REST incremental start convention',
    );
  }
  const first = snapshots[0];
  const end = snapshots.at(-1);
  const start =
    serverStart === 'inclusive'
      ? first?.['snapshot-id']
      : first?.['parent-snapshot-id'];
  if (start != null && end) {
    return {
      'start-snapshot-id': start,
      'end-snapshot-id': end['snapshot-id'],
    };
  }
}

export function splitAppendLineageRange(
  snapshots: readonly Snapshot[],
  original: RestAppendRange,
): { snapshot: Snapshot; snapshots: Snapshot[]; range: RestAppendRange }[] {
  const boundary = snapshots.findIndex(
    (snapshot) => snapshot['first-row-id'] !== undefined,
  );
  if (boundary <= 0) {
    return [];
  }
  const before = snapshots.slice(0, boundary);
  const after = snapshots.slice(boundary);
  const hasAppends = (part: Snapshot[]) =>
    part.some((snapshot) => snapshot.summary?.operation === 'append');
  if (!hasAppends(before) || !hasAppends(after)) {
    return [];
  }
  const convention = original['start-snapshot-id'] ===
    snapshots[0]?.['snapshot-id'] ? 'inclusive' : 'exclusive';
  return [before, after].map((part) => {
    const snapshot = part.at(-1);
    const range = appendScanRange(part, convention);
    if (!snapshot || !range) {
      throw catalogError(
        'INVALID_OPERATION',
        'The REST incremental range has no start boundary for this server',
      );
    }
    return { snapshot, snapshots: part, range };
  });
}
