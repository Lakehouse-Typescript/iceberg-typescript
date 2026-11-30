import { orcMagic, orcMagicText, orcSoftwareVersion } from '../constants.js';
import { IcebergError } from '../../errors.js';
import { AesGcmFileWriter } from '../../encryption/index.js';
import type { EncryptionWriter } from '../../encryption/index.js';
import { indexSchema } from '../../metadata/index.js';
import type { Schema } from '../../metadata/index.js';
import { Calendar, Stream } from '../schema.js';
import {
  encryptOrcStream,
  orcWriteStream,
  prepareOrcWriteEncryption,
} from './encryption.js';
import type {
  OrcColumnEncryptionOptions,
  OrcWriteEncryption,
} from './encryption.js';
import { orcTypeMessage, orcWriteSchema } from './schema.js';
import type { OrcWriteColumn } from './schema.js';
import {
  encodeOrcStripe,
  OrcStripeTimezoneError,
} from './streams.js';
import { mergeColumnStatistics, orcColumnStatistics } from './statistics.js';
import type { OrcColumnStatistics } from './statistics.js';
import { OrcProtoWriter, orcWriteCompression } from './wire.js';
import {
  checkOrcWriteBytes, OrcFileTailLimitError, OrcWriteLimitError,
  orcWriteStreamLimit,
} from './limits.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

interface StripeLayout {
  offset: bigint;
  dataLength: number;
  footerLength: number;
  rowCount: number;
  stats: OrcColumnStatistics[];
  encryptedStats?: OrcColumnStatistics[];
}

function stripeSize(properties: Readonly<Record<string, string>>): number {
  const text = properties['write.orc.stripe-size-bytes'];
  if (text === undefined) {
    return 64 * bytesPerMebibyte;
  }
  const bytes = /^\+?\d+$/.test(text) ? Number(text) : 0;
  if (!Number.isSafeInteger(bytes) || bytes < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid ORC stripe size ${text}`,
    );
  }
  return bytes;
}

function columnStatistics(
  stripes: readonly (readonly OrcColumnStatistics[])[],
  count: number,
): OrcColumnStatistics[] {
  const stats = Array.from({ length: count }, (): OrcColumnStatistics => ({
    count: 0n,
    hasNull: false,
    bytes: 0n,
  }));
  for (const stripe of stripes) {
    for (const [index, value] of stripe.entries()) {
      const merged = stats[index];
      if (!merged) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Invalid ORC stripe statistics',
        );
      }
      mergeColumnStatistics(merged, value);
    }
  }
  return stats;
}

export class OrcFileWriter {
  private readonly columns: OrcWriteColumn[];
  private readonly compression: ReturnType<typeof orcWriteCompression>;
  private readonly stripeSize: number;
  private readonly maxStreamBytes: number;
  private readonly encryption: AesGcmFileWriter | undefined;
  private readonly stripes: StripeLayout[] = [];
  private preparedTail: ReturnType<OrcFileWriter['tail']> | undefined;
  private offset = BigInt(orcMagic.length);
  private finished = false;

  constructor(
    schema: Schema,
    properties: Readonly<Record<string, string>> = {},
    encryption?: EncryptionWriter,
    private readonly columnEncryption?: OrcWriteEncryption,
  ) {
    this.columns = orcWriteSchema(schema);
    const compression = orcWriteCompression(properties);
    const maxStreamBytes = orcWriteStreamLimit(properties);
    this.compression = {
      ...compression,
      encode(data) {
        checkOrcWriteBytes(
          data.length, maxStreamBytes, 'ORC decoded stream size',
        );
        return compression.encode(data);
      },
    };
    this.maxStreamBytes = maxStreamBytes;
    this.stripeSize = stripeSize(properties);
    this.encryption = encryption && new AesGcmFileWriter(encryption);
  }

  get bufferedByteLength(): bigint {
    return BigInt(this.preparedTail?.tail.length ?? 0) +
      (this.encryption?.bufferedByteLength ?? 0n);
  }

  append(
    rows: readonly unknown[],
    remainingBytes?: bigint,
    validate?: () => void,
  ): Buffer | undefined {
    if (this.finished) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot append to a closed ORC writer',
      );
    }
    if (rows.length === 0) {
      return Buffer.alloc(0);
    }
    const root = this.columns[0];
    if (!root) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing ORC file schema');
    }
    const parts: Uint8Array[] = this.stripes.length ? [] : [orcMagic];
    const accepted: StripeLayout[] = [];
    const ends = [rows.length];
    let start = 0;
    let offset = this.offset;
    for (let end = ends.pop(); end !== undefined; end = ends.pop()) {
      const batch =
        start === 0 && end === rows.length ? rows : rows.slice(start, end);
      let stripe: ReturnType<typeof encodeOrcStripe> | undefined;
      const columnEncryption = this.columnEncryption && {
        configuration: this.columnEncryption,
        stripeId: this.stripes.length + accepted.length + 1,
      };
      try {
        stripe = encodeOrcStripe(
          root,
          this.columns.length,
          batch,
          this.compression.encode,
          this.maxStreamBytes,
          columnEncryption,
        );
      } catch (error) {
        if (
          batch.length === 1 ||
          !(error instanceof OrcStripeTimezoneError ||
            error instanceof OrcWriteLimitError)
        ) {
          throw error;
        }
      }
      if (
        !stripe ||
        (batch.length > 1 &&
          stripe.dataLength + stripe.footer.length > this.stripeSize)
      ) {
        ends.push(end, start + Math.floor(batch.length / 2));
        continue;
      }
      const { data, footer, dataLength, rowCount, stats } = stripe;
      parts.push(...data, footer);
      accepted.push({
        offset,
        dataLength,
        footerLength: footer.length,
        rowCount,
        stats,
        ...(stripe.encryptedStats && { encryptedStats: stripe.encryptedStats }),
      });
      offset += BigInt(dataLength + footer.length);
      start = end;
    }
    const layout = this.appendTail(accepted, offset, remainingBytes);
    if (!layout) {
      return;
    }
    validate?.();
    this.stripes.push(...accepted);
    this.preparedTail = layout;
    this.offset = offset;
    return Buffer.concat(
      this.encryption ? [...this.encryption.append(parts)] : parts,
    );
  }

  private appendTail(
    stripes: readonly StripeLayout[],
    offset: bigint,
    remainingBytes: bigint | undefined,
  ) {
    let layout: ReturnType<OrcFileWriter['tail']>;
    try {
      layout = this.tail([...this.stripes, ...stripes], offset);
    } catch (error) {
      if (!(error instanceof OrcWriteLimitError)) {
        throw error;
      }
      if (remainingBytes !== undefined) {
        return;
      }
      throw new OrcFileTailLimitError(error.message, { cause: error });
    }
    if (remainingBytes !== undefined) {
      const length =
        offset -
        this.offset +
        BigInt(
          layout.tail.length + (this.stripes.length ? 0 : orcMagic.length),
        );
      if (
        (this.encryption?.remainingLength(length) ?? length) > remainingBytes
      ) {
        return;
      }
    }
    return layout;
  }

  private tail(stripes: readonly StripeLayout[], end: bigint) {
    const metadata = new OrcProtoWriter();
    const footer = new OrcProtoWriter().uint(1, orcMagic.length).uint(2, end);
    let rows = 0n;
    for (const [index, stripe] of stripes.entries()) {
      const { offset, dataLength, footerLength, rowCount, stats } = stripe;
      const info = new OrcProtoWriter()
        .uint(1, offset)
        .uint(2, 0)
        .uint(3, dataLength)
        .uint(4, footerLength)
        .uint(5, rowCount);
      if (index === 0 && this.columnEncryption) {
        info.uint(6, 1);
        for (const variant of this.columnEncryption.variants) {
          info.bytes(7, variant.data.encryptedKey);
        }
      }
      footer.message(3, info);
      const columnStats = new OrcProtoWriter();
      for (const column of stats) {
        columnStats.message(1, orcColumnStatistics(column));
      }
      metadata.message(1, columnStats);
      rows += BigInt(rowCount);
    }
    const totals = columnStatistics(
      stripes.map((stripe) => stripe.stats),
      this.columns.length,
    );
    for (const column of this.columns) {
      footer.message(4, orcTypeMessage(column));
    }
    footer.uint(6, rows);
    for (const column of totals) {
      footer.message(7, orcColumnStatistics(column));
    }
    footer
      .uint(8, 0)
      .uint(11, Calendar.ProlepticGregorian)
      .text(12, orcSoftwareVersion);

    const encryption =
      this.columnEncryption &&
      this.encryptedStatistics(stripes, this.columnEncryption);
    if (encryption) {
      footer.message(10, encryption.metadata, this.maxStreamBytes);
    }
    const meta = this.compression.encode(
      metadata.finish(this.maxStreamBytes),
    );
    const data = this.compression.encode(footer.finish(this.maxStreamBytes));
    const script = new OrcProtoWriter()
      .uint(1, data.length)
      .uint(2, this.compression.kind)
      .uint(3, this.compression.blockSize)
      .packed(4, [0, 12])
      .uint(5, meta.length)
      .text(8000, orcMagicText);
    if (encryption) {
      script.uint(7, encryption.stripeBytes);
    }
    const postscript = script.finish();
    return {
      tail: Buffer.concat([
        ...(encryption?.stripes ?? []),
        meta,
        data,
        postscript,
        Buffer.of(postscript.length),
      ]),
      totals,
    };
  }

  private encryptedStatistics(
    stripes: readonly StripeLayout[],
    { provider, variants }: OrcWriteEncryption,
  ) {
    const metadata = new OrcProtoWriter().uint(4, provider).message(
      1,
      new OrcProtoWriter().text(1, 'nullify').packed(
        3,
        variants.map((variant) => variant.root),
      ),
    );
    const allStats = stripes.map((stripe) => {
      if (!stripe.encryptedStats) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Missing ORC encrypted stripe statistics',
        );
      }
      return stripe.encryptedStats;
    });
    const totals = columnStatistics(allStats, this.columns.length);
    const keyIds = new Map<string, number>();
    const streams: Buffer[] = [];
    let stripeBytes = 0;
    const stripeId = stripes.length + 1;
    for (const { root, last, name, version, algorithm, footer } of variants) {
      const identity = JSON.stringify([name, version, algorithm]);
      let keyId = keyIds.get(identity);
      if (keyId === undefined) {
        keyId = keyIds.size;
        keyIds.set(identity, keyId);
        metadata.message(
          2,
          new OrcProtoWriter()
            .text(1, name)
            .uint(2, version)
            .uint(3, algorithm === 'aes-128-ctr' ? 1 : 2),
        );
      }
      const variant = new OrcProtoWriter()
        .uint(1, root)
        .uint(2, keyId)
        .bytes(3, footer.encryptedKey);
      const fileStats = new OrcProtoWriter();
      for (let column = root; column <= last; column++) {
        const total = totals[column];
        if (!total) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Missing ORC encrypted file statistics',
          );
        }
        fileStats.message(1, orcColumnStatistics(total));
        const columnStats = new OrcProtoWriter();
        for (const layout of allStats) {
          const stats = layout[column];
          if (!stats) {
            throw new IcebergError(
              'INTERNAL_ERROR',
              'Missing ORC encrypted column statistics',
            );
          }
          columnStats.message(1, orcColumnStatistics(stats));
        }
        const encrypted = encryptOrcStream(
          this.compression.encode(columnStats.finish(this.maxStreamBytes)),
          column,
          Stream.StripeStatistics,
          stripeId,
          algorithm,
          footer.key,
        );
        streams.push(encrypted);
        stripeBytes += encrypted.length;
        variant.message(
          4,
          orcWriteStream(Stream.StripeStatistics, column, encrypted.length),
        );
      }
      variant.bytes(
        5,
        encryptOrcStream(
          this.compression.encode(fileStats.finish(this.maxStreamBytes)),
          root,
          Stream.FileStatistics,
          stripeId,
          algorithm,
          footer.key,
        ),
      );
      metadata.message(3, variant);
    }
    return { metadata, stripes: streams, stripeBytes };
  }

  finish(): {
    bytes: Uint8Array;
    splitOffsets: bigint[];
    columnSizes: Map<number, bigint>;
    keyMetadata?: Uint8Array;
  } {
    if (this.finished) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot finish a closed ORC writer',
      );
    }
    this.finished = true;
    const { tail, totals } =
      this.preparedTail ?? this.tail(this.stripes, this.offset);
    this.preparedTail = undefined;
    const output = this.stripes.length ? [tail] : [orcMagic, tail];
    const splitOffsets = this.stripes.map((stripe) => stripe.offset);
    const columnSizes = new Map(
      this.columns.flatMap(({ field, column }) => {
        const stats = totals[column];
        return field.id !== undefined && stats ? [[field.id, stats.bytes]] : [];
      }),
    );
    if (!this.encryption) {
      return { bytes: Buffer.concat(output), splitOffsets, columnSizes };
    }
    const parts = [...this.encryption.append(output)];
    const { bytes: last, keyMetadata } = this.encryption.finish();
    if (last) {
      parts.push(last);
    }
    return {
      bytes: Buffer.concat(parts),
      keyMetadata,
      splitOffsets,
      columnSizes,
    };
  }
}

export function encodeOrc(
  schema: Schema,
  rows: readonly unknown[],
  properties?: Readonly<Record<string, string>>,
  encryption?: EncryptionWriter,
) {
  return encodeOrcWith(new OrcFileWriter(schema, properties, encryption), rows);
}

export function prepareOrcColumnEncryption(
  schema: Schema,
  options: OrcColumnEncryptionOptions,
): Promise<OrcWriteEncryption> {
  const root = orcWriteSchema(schema)[0];
  if (!root) {
    throw new IcebergError('INTERNAL_ERROR', 'Missing ORC file schema');
  }
  return prepareOrcWriteEncryption(root, options);
}

export async function encodeEncryptedOrc(
  schema: Schema,
  rows: readonly unknown[],
  options: OrcColumnEncryptionOptions,
  properties?: Readonly<Record<string, string>>,
) {
  const fileSchema = structuredClone(schema);
  indexSchema(fileSchema, true);
  const encryption = await prepareOrcColumnEncryption(fileSchema, options);
  return encodeOrcWith(
    new OrcFileWriter(fileSchema, properties, undefined, encryption),
    rows,
  );
}

function encodeOrcWith(writer: OrcFileWriter, rows: readonly unknown[]) {
  const data = writer.append(rows);
  if (!data) {
    throw new IcebergError('INTERNAL_ERROR', 'Could not encode ORC rows');
  }
  const { bytes, ...layout } = writer.finish();
  return { bytes: Buffer.concat([data, bytes]), ...layout };
}
