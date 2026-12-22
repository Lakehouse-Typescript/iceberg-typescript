import { requiredValue } from '../../required-value.js';
import { validateAvroSchema, type AvroSchema } from '../schema/index.js';
import {
  compile,
  compileCheckedSchema,
  type AvroDatumType,
} from '../schema/type.js';
import { parseIcebergJson } from '../../metadata/json.js';
import { object } from '../../metadata/schema/values.js';
import { decodeAvroText } from '../text.js';
import {
  IcebergError, getIcebergErrorCode, withIcebergErrorCode,
} from '../../errors.js';

export interface AvroHeader {
  metadata: Record<string, Buffer>;
  schema: AvroSchema;
  codec: string;
  type: AvroDatumType;
  sync: Buffer;
  offset: number;
}

export const magic = Buffer.from([0x4f, 0x62, 0x6a, 1]);
export const metadataType = compile({ type: 'map', values: 'bytes' });
export const AVRO_SYNC_BYTES = 16;

type AvroHeaderSchema = Pick<AvroHeader, 'schema' | 'type'> & {
  omittedFieldDefaults: boolean;
};
const avroHeaderTypes = new Map<string, AvroHeaderSchema>();

export function containerSchema(
  schema: unknown,
  completeRecords: boolean,
): AvroHeaderSchema {
  validateAvroSchema(schema);
  let type: AvroDatumType | undefined;
  return {
    schema,
    get type() {
      // Complete records carry every field in the physical layout.
      return type ??= compileCheckedSchema(schema, completeRecords);
    },
    omittedFieldDefaults: completeRecords,
  };
}

export function headerSchema(
  text: string,
  cacheType: boolean,
  completeRecords = false,
): AvroHeaderSchema {
  const cache = cacheType && text.length <= 16_384;
  const cached = cache && avroHeaderTypes.get(text);
  if (cached && (completeRecords || !cached.omittedFieldDefaults)) {
    return cached;
  }
  const parsed = containerSchema(parseIcebergJson(text), completeRecords);
  if (cache) {
    const first = avroHeaderTypes.keys().next();
    if (!cached && avroHeaderTypes.size === 32) {
      avroHeaderTypes.delete(requiredValue(
        first.value,
        'oldest cached Avro header schema key',
      ));
    }
    avroHeaderTypes.set(text, parsed);
  }
  return parsed;
}

export function corruptData(error: unknown): never {
  if (
    error instanceof Error &&
    getIcebergErrorCode(error) !== 'DATA_SIZE_LIMIT'
  ) {
    throw withIcebergErrorCode(error, 'CORRUPT_DATA');
  }
  throw error;
}

export function readAvroHeader(
  bytes: Buffer,
  cacheType: boolean,
): AvroHeader | undefined {
  const header = parseAvroHeader(bytes, cacheType);
  if (header) {
    void header.type;
  }
  return header;
}

export function parseAvroHeader(
  bytes: Buffer,
  cacheType: boolean,
): AvroHeader | undefined {
  if (!bytes.subarray(0, magic.length).equals(magic)) {
    throw new IcebergError('CORRUPT_DATA', 'Expected an Avro object container');
  }
  const header = metadataType.decode(bytes, magic.length);
  const offset = header.offset + AVRO_SYNC_BYTES;
  if (header.offset < 0 || offset > bytes.length) {
    return;
  }
  const metadata = Object.fromEntries(
    Object.entries(object(header.value, 'Avro container metadata')).map(
      ([key, value]): [string, Buffer] => {
        if (!Buffer.isBuffer(value)) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Invalid Avro metadata value for ${key}`,
          );
        }
        return [key, value];
      },
    ),
  );
  const schemaBytes = metadata['avro.schema'];
  if (!schemaBytes) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Avro schema');
  }
  let decoded: AvroHeaderSchema;
  try {
    decoded = headerSchema(decodeAvroText(schemaBytes), cacheType, true);
  } catch (error) {
    return corruptData(error);
  }
  const codec = metadata['avro.codec']
    ? decodeAvroText(metadata['avro.codec']) : 'null';
  const sync = Buffer.from(bytes.subarray(header.offset, offset));
  return {
    metadata, schema: decoded.schema, codec, sync, offset,
    get type() {
      try {
        return decoded.type;
      } catch (error) {
        return corruptData(error);
      }
    },
  };
}

export function updateAvroHeaderMetadata(
  input: Uint8Array,
  attributes: Readonly<Record<string, Buffer>>,
): Buffer {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  const header = readAvroHeader(bytes, true);
  if (!header) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Avro header');
  }
  const metadata = metadataType.toBuffer({ ...header.metadata, ...attributes });
  return Buffer.concat([
    magic,
    metadata,
    header.sync,
    bytes.subarray(header.offset),
  ]);
}
