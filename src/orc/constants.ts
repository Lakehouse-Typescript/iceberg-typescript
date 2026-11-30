import { bytesPerKibibyte } from '../units/bytes.js';

export const orcSoftwareVersion = 'iceberg-typescript';
export const orcMagicText = 'ORC';
export const orcMagic = Buffer.from(orcMagicText);
export const defaultOrcCompressionBlockBytes = 256 * bytesPerKibibyte;

export const orcAttribute = Object.freeze({
  fieldId: 'iceberg.id',
  required: 'iceberg.required',
  binaryType: 'iceberg.binary-type',
  length: 'iceberg.length',
  timestampUnit: 'iceberg.timestamp-unit',
  longType: 'iceberg.long-type',
  structType: 'iceberg.struct-type',
});
