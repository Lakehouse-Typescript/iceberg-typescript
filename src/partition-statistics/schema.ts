import type { FileIO } from '../io/files/file-io.js';
import type { TableMetadata, Primitive, Schema, Field }
  from '../metadata/index.js';
import type {
  ComputePartitionStatisticsOptions,
} from './model.js';
import { readStatisticsFile } from './read-file.js';

export async function recoverStatisticsTypes(
  io: FileIO,
  table: TableMetadata,
  unfamiliar: ReadonlySet<number>,
  storedTypes: Map<number, Primitive>,
  options: ComputePartitionStatisticsOptions,
): Promise<void> {
  const missing = new Set([...unfamiliar].filter((id) => !storedTypes.has(id)));
  if (!missing.size) {
    return;
  }
  const noRows: Schema = { type: 'struct', 'schema-id': 0, fields: [] };
  for (const file of (table['partition-statistics'] ?? []).toReversed()) {
    options.signal?.throwIfAborted();
    await readStatisticsFile(io, file, noRows, {
      ...(options.orc?.keyProvider && {
        orc: { keyProvider: options.orc.keyProvider },
      }),
      resolveSchema: (typeOf) => {
        for (const id of missing) {
          const type = typeOf([1, id]);
          if (type !== undefined) {
            storedTypes.set(id, type);
            missing.delete(id);
          }
        }
        return null;
      },
    }).next();
    if (!missing.size) {
      return;
    }
  }
}

export function statsSchema(
  table: TableMetadata,
  fields: Field[],
  write: boolean,
): Schema {
  const v3 = table['format-version'] >= 3;
  const requiredDeletes = v3 && write;
  const dvCount: Field = {
    id: 13,
    name: 'dv_count',
    required: true,
    type: 'int',
    'initial-default': 0,
  };
  return {
    type: 'struct',
    'schema-id': 0,
    fields: [
      {
        id: 1,
        name: 'partition',
        required: true,
        type: { type: 'struct', fields },
      },
      { id: 2, name: 'spec_id', required: true, type: 'int' },
      { id: 3, name: 'data_record_count', required: true, type: 'long' },
      { id: 4, name: 'data_file_count', required: true, type: 'int' },
      {
        id: 5,
        name: 'total_data_file_size_in_bytes',
        required: true,
        type: 'long',
      },
      {
        id: 6,
        name: 'position_delete_record_count',
        required: requiredDeletes,
        type: 'long',
      },
      {
        id: 7,
        name: 'position_delete_file_count',
        required: requiredDeletes,
        type: 'int',
      },
      {
        id: 8,
        name: 'equality_delete_record_count',
        required: requiredDeletes,
        type: 'long',
      },
      {
        id: 9,
        name: 'equality_delete_file_count',
        required: requiredDeletes,
        type: 'int',
      },
      { id: 10, name: 'total_record_count', required: false, type: 'long' },
      { id: 11, name: 'last_updated_at', required: false, type: 'long' },
      {
        id: 12,
        name: 'last_updated_snapshot_id',
        required: false,
        type: 'long',
      },
      ...(v3 ? [dvCount] : []),
    ],
  };
}
