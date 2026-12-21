import { invalidMetadata } from '../../errors.js';
import { checkOptionalStrings } from '../schema/values.js';

export function checkSnapshotEncryption(
  snapshot: Record<string, unknown>,
  id: bigint,
): void {
  checkOptionalStrings(snapshot, [
    'key-id', 'encrypted-key-metadata', 'encrypted-by-id',
  ]);
  if (
    snapshot['encrypted-by-id'] !== undefined &&
    snapshot['encrypted-key-metadata'] === undefined
  ) {
    invalidMetadata(`Snapshot ${id} has encrypted-by-id without key metadata`);
  }
  if (
    snapshot['encrypted-key-metadata'] !== undefined &&
    (snapshot['root-manifest'] === undefined ||
      snapshot['key-id'] !== undefined)
  ) {
    invalidMetadata(`Snapshot ${id} has conflicting encryption metadata`);
  }
}
