import type {
  TableMetadata,
  ValidatedTableMetadata,
} from '../metadata/types.js';

export function isValidatedTableMetadata(
  state: TableMetadata,
): state is ValidatedTableMetadata {
  const version = state['format-version'];
  if (version === 1) {
    return true;
  }
  if (version !== 2 && version !== 3 && version !== 4) {
    return false;
  }
  const sequenced = typeof state['table-uuid'] === 'string' &&
    typeof state['last-sequence-number'] === 'bigint' &&
    Array.isArray(state.schemas) &&
    typeof state['current-schema-id'] === 'number' &&
    Array.isArray(state['partition-specs']) &&
    typeof state['default-spec-id'] === 'number' &&
    typeof state['last-partition-id'] === 'number' &&
    Array.isArray(state['sort-orders']) &&
    typeof state['default-sort-order-id'] === 'number';
  return sequenced &&
    (version === 2 || typeof state['next-row-id'] === 'bigint');
}
