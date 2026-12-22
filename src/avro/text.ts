import { isUtf8 } from 'node:buffer';
import { IcebergError } from '../errors.js';

export function decodeAvroText(bytes: Buffer): string {
  if (!isUtf8(bytes)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid UTF-8 in Avro string');
  }
  return bytes.toString('utf8');
}
