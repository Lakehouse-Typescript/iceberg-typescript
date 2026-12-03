import type { AvroSchema, AvroNode } from '../../avro/index.js';
import type { AvroNonUnionSchema } from '../../avro/schema/index.js';
import { record, avroField } from '../../avro/records/schema.js';

export const list = (items: AvroSchema, id: number): AvroNode => ({
  type: 'array',
  items,
  'element-id': id,
});
export const intMap = (
  keyId: number,
  valueId: number,
  type: AvroNonUnionSchema,
): AvroNode => ({
  type: 'array',
  logicalType: 'map',
  items: record(`k${keyId}_v${valueId}`, [
    avroField('key', keyId, 'int'),
    avroField('value', valueId, type),
  ]),
});

export function bytesForAvro(
  value: Uint8Array | null | undefined,
): Buffer | null {
  return value == null ? null : Buffer.from(value);
}
