import { IcebergError } from '../../errors.js';
import { Encoding, Stream } from '../schema.js';
import { encryptOrcStream, orcWriteStream } from './encryption.js';
import type { OrcWriteEncryption } from './encryption.js';
import { orcNullPresence, OrcProtoWriter } from './wire.js';
import type { OrcIntegerBounds, OrcColumnStatistics } from './statistics.js';
import type { OrcWriteStripe } from './streams.js';

type StripeEncryption = { configuration: OrcWriteEncryption; stripeId: number };

export class OrcStripeOutput {
  private readonly data: Uint8Array[] = [];
  private readonly stats: OrcColumnStatistics[] = [];
  private readonly footer = new OrcProtoWriter();
  private readonly variants: {
    variant: OrcWriteEncryption['variants'][number];
    footer: OrcProtoWriter;
    data: Buffer[];
  }[] | undefined;
  private readonly masks: Map<number, OrcColumnStatistics> | undefined;
  private dataLength = 0;

  constructor(
    private readonly compress: (data: Buffer) => Buffer,
    private readonly maxStreamBytes: number,
    private readonly encryption: StripeEncryption | undefined,
  ) {
    this.variants = encryption?.configuration.variants.map((variant) => ({
      variant,
      footer: new OrcProtoWriter(),
      data: [],
    }));
    this.masks = this.variants && new Map<number, OrcColumnStatistics>();
  }

  startColumn(
    column: number,
    count: number,
    present: number,
    hasNull: boolean,
  ): void {
    const { stats, encryption, variants, footer, data, masks, compress } = this;
    stats[column] = {
      count: BigInt(present),
      hasNull,
      bytes: 0n,
    };
    const variant = encryption?.configuration.columnVariants.get(column);
    if (
      variant !== undefined &&
      variants?.[variant]?.variant.root === column
    ) {
      const presence = compress(orcNullPresence(count));
      footer.message(
        1,
        orcWriteStream(Stream.Present, column, presence.length),
      );
      data.push(presence);
      this.dataLength += presence.length;
      masks?.set(column, {
        count: 0n,
        hasNull: count > 0,
        bytes: BigInt(presence.length),
      });
    }
  }

  setBounds(column: number, bounds: OrcIntegerBounds | undefined): void {
    const stats = this.stats[column];
    if (stats && bounds) {
      stats.bounds = bounds;
    }
  }

  writeStream(column: number, kind: Stream, raw: Buffer): void {
    const { stats, encryption, variants, footer, data, compress } = this;
    const statistics = stats[column];
    if (!statistics) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing ORC column statistics');
    }
    const bytes = compress(raw);
    const variantId = encryption?.configuration.columnVariants.get(column);
    const encrypted =
      variantId === undefined ? undefined : variants?.[variantId];
    const stream = orcWriteStream(kind, column, bytes.length);
    if (encrypted && encryption) {
      const { variant } = encrypted;
      encrypted.footer.message(1, stream);
      encrypted.data.push(
        encryptOrcStream(
          bytes,
          column,
          kind,
          encryption.stripeId,
          variant.algorithm,
          variant.data.key,
        ),
      );
    } else {
      footer.message(1, stream);
      data.push(bytes);
    }
    this.dataLength += bytes.length;
    statistics.bytes += BigInt(bytes.length);
  }

  finish(
    columnCount: number,
    timezone: string,
    rowCount: number,
  ): OrcWriteStripe {
    const { stats, encryption, variants, footer, data, masks, compress } = this;
    for (let i = 0; i < columnCount; i++) {
      footer.message(2, new OrcProtoWriter().uint(1, Encoding.Direct));
    }
    footer.text(3, timezone);
    const finishFooter = () => compress(footer.finish(this.maxStreamBytes));
    if (encryption && variants) {
      let encryptedLength = 0;
      for (const entry of variants) {
        const { variant, footer: variantFooter, data: streams } = entry;
        for (let column = variant.root; column <= variant.last; column++) {
          variantFooter.message(
            2,
            new OrcProtoWriter().uint(1, Encoding.Direct),
          );
        }
        footer.message(4, variantFooter);
        for (const stream of streams) {
          data.push(stream);
          encryptedLength += stream.length;
        }
      }
      footer.message(
        1,
        orcWriteStream(Stream.EncryptedData, 0, encryptedLength),
      );
      const publicStats = stats.map((column, index) =>
        encryption.configuration.columnVariants.has(index)
          ? (masks?.get(index) ?? { count: 0n, hasNull: false, bytes: 0n })
          : column,
      );
      return {
        data,
        footer: finishFooter(),
        dataLength: this.dataLength,
        rowCount,
        stats: publicStats,
        encryptedStats: stats,
      };
    }
    return {
      data,
      footer: finishFooter(),
      dataLength: this.dataLength,
      rowCount,
      stats,
    };
  }
}
