import { IcebergError } from '../../errors.js';
import type { SnapshotKeyUpdates } from '../../encryption/index.js';
import type { Snapshot } from '../../metadata/index.js';

export function setSnapshotEncryption(
  snapshot: Snapshot,
  keys: SnapshotKeyUpdates,
): void {
  delete snapshot['key-id'];
  delete snapshot['encrypted-key-metadata'];
  delete snapshot['encrypted-by-id'];
  if (snapshot['root-manifest'] === undefined) {
    snapshot['key-id'] = keys.keyId;
    return;
  }
  const reference = keys.added.find((key) => key['key-id'] === keys.keyId);
  if (!reference || !reference['encrypted-by-id']) {
    throw new IcebergError(
      'INTERNAL_ERROR', 'Missing root manifest key metadata',
    );
  }
  snapshot['encrypted-key-metadata'] = reference['encrypted-key-metadata'];
  snapshot['encrypted-by-id'] = reference['encrypted-by-id'];
  keys.added = keys.added.filter((key) => key !== reference);
}
