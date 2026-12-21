import type { SchemaInput } from '../../metadata/index.js';
import { cloneSchema } from '../../metadata/schema/schema.js';

/** Captures caller-owned schema guards before an asynchronous write starts. */
export function snapshotSchemaGuard<T extends { expectedSchema?: SchemaInput }>(
  options: T,
): T {
  return {
    ...options,
    ...(options.expectedSchema && {
      expectedSchema: cloneSchema(options.expectedSchema),
    }),
  };
}
