import { avroFieldNames } from '../../avro/records/schema.js';
import type { AvroField } from '../../avro/schema/index.js';
import type { PartitionSpec } from '../../metadata/index.js';
import { manifestField, manifestMetricFields } from '../wire.js';

export const entryFieldIds = new Map([
  ['status', manifestField.status],
  ['snapshot_id', manifestField.snapshotId],
  ['data_file', manifestField.dataFile],
  ['sequence_number', manifestField.sequenceNumber],
  ['file_sequence_number', manifestField.fileSequenceNumber],
]);

export const fileFieldIds = new Map<string, number>([
  ['file_path', manifestField.filePath],
  ['file_format', manifestField.fileFormat],
  ['partition', manifestField.partition],
  ['record_count', manifestField.recordCount],
  ['file_size_in_bytes', manifestField.fileSize],
  ['key_metadata', manifestField.keyMetadata],
  ['split_offsets', manifestField.splitOffsets],
  ['content', manifestField.content],
  ['equality_ids', manifestField.equalityIds],
  ['sort_order_id', manifestField.sortOrderId],
  ['first_row_id', manifestField.firstRowId],
  ['referenced_data_file', manifestField.referencedDataFile],
  ['content_offset', manifestField.contentOffset],
  ['content_size_in_bytes', manifestField.contentSize],
  ...manifestMetricFields.map(([, name, id]): [string, number] => [name, id]),
]);

export function manifestFileFieldRemap(fields: ReadonlyMap<number, AvroField>) {
  // Normalize files with alternate Avro names by Iceberg field ID.
  const names = Array.from(fileFieldIds, ([name, id]):
    [name: string, source: string | undefined] =>
    [name, fields.get(id)?.name],
  );
  if (names.every(([name, source]) => source === name)) {
    return;
  }
  const values: Record<string, unknown> = {};
  Object.setPrototypeOf(values, null);
  return (row: Readonly<Record<string, unknown>>) => {
    for (const [name, source] of names) {
      values[name] = source === undefined ? undefined : row[source];
    }
    return values;
  };
}

const partitions = new WeakMap<PartitionSpec, ReadonlyMap<string, number>>();

export function partitionFieldIds(
  spec: PartitionSpec,
): ReadonlyMap<string, number> {
  let names = partitions.get(spec);
  if (!names) {
    const id = (field: PartitionSpec['fields'][number]) => field['field-id'];
    names = new Map(avroFieldNames(spec.fields, id).map(({ name, field }) => [
      name, id(field),
    ]));
    partitions.set(spec, names);
  }
  return names;
}

export const listFieldIds = new Map([
  ['manifest_path', 500],
  ['manifest_length', 501],
  ['partition_spec_id', 502],
  ['added_snapshot_id', 503],
  ['added_files_count', 504],
  ['existing_files_count', 505],
  ['deleted_files_count', 506],
  ['added_data_files_count', 504],
  ['existing_data_files_count', 505],
  ['deleted_data_files_count', 506],
  ['partitions', 507],
  ['added_rows_count', 512],
  ['existing_rows_count', 513],
  ['deleted_rows_count', 514],
  ['sequence_number', 515],
  ['min_sequence_number', 516],
  ['content', 517],
  ['key_metadata', 519],
  ['first_row_id', 520],
]);

export const summaryFieldIds = new Map([
  ['contains_null', 509],
  ['lower_bound', 510],
  ['upper_bound', 511],
  ['contains_nan', 518],
]);
