import type { Field } from '../types.js';

export const rowIdField = Object.freeze({
  id: 2147483540, name: '_row_id', type: 'long', required: false,
}) satisfies Field;

export const sequenceField = Object.freeze({
  id: 2147483539,
  name: '_last_updated_sequence_number',
  type: 'long',
  required: false,
}) satisfies Field;

export const timestampField = Object.freeze({
  id: 2147483538,
  name: '_last_updated_timestamp',
  type: 'timestamptz',
  required: false,
}) satisfies Field;

export function isLineageMetadataId(id: number): boolean {
  return id === rowIdField.id || id === sequenceField.id ||
    id === timestampField.id;
}

export const rowPositionField = Object.freeze({
  id: 2147483645, name: '_pos', type: 'long', required: true,
}) satisfies Field;

export const partitionField = {
  id: 2147483642,
  name: '_partition',
  type: { type: 'struct', fields: [] },
  required: false,
} satisfies Field;

export const scanMetadataFields: readonly Field[] = [
  { id: 2147483646, name: '_file', type: 'string', required: true },
  rowPositionField,
  { id: 2147483644, name: '_deleted', type: 'boolean', required: true },
  { id: 2147483643, name: '_spec_id', type: 'int', required: true },
  partitionField,
  rowIdField,
  sequenceField,
  timestampField,
];

export const positionDeletePathField = Object.freeze({
  id: 2147483546, name: 'file_path', type: 'string', required: true,
}) satisfies Field;

export const positionDeletePositionField = Object.freeze({
  id: 2147483545, name: 'pos', type: 'long', required: true,
}) satisfies Field;

export const positionDeleteRow = Object.freeze({
  id: 2147483544, name: 'row', required: true,
});
