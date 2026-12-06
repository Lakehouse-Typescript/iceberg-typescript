import { IcebergError } from '../errors.js';

export function requireManifestPartitionSpec<Value>(
  specs: ReadonlyMap<number, Value>,
  specId: number,
): Value {
  const spec = specs.get(specId);
  if (!spec) {
    throw new IcebergError(
      'INVALID_METADATA', `Unknown manifest partition spec ${specId}`,
    );
  }
  return spec;
}
