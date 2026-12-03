import { writeRleBitPackedHybridRange } from '../../hybrid-encoding.js';
import type { ByteWriter } from '../pages/byte-writer.js';
import type { PageSpan } from './pages.js';
import type { PageData } from './nested-values.js';

export function writeDefinitionLevels(
  writer: ByteWriter,
  { definitionLevels, maxDefinitionLevel }: PageData,
  { start, end, nullCount }: PageSpan,
  lengthPrefix = false,
): number {
  if (!maxDefinitionLevel) {
    return 0;
  }
  const offset = writer.offset;
  if (lengthPrefix) {
    writer.appendUint32(0);
  }
  const payloadStart = writer.offset;
  const count = end - start;
  if (maxDefinitionLevel === 1 && (!nullCount || nullCount === count)) {
    const present = Number(nullCount === 0);
    if (count >= 8) {
      writer.appendVarInt(count * 2);
      writer.appendUint8(present);
    } else if (count) {
      // One bit-packed group padded to eight values.
      writer.appendUint8(3);
      writer.appendUint8(present * ((1 << count) - 1));
    }
  } else {
    writeRleBitPackedHybridRange(
      writer, definitionLevels, 32 - Math.clz32(maxDefinitionLevel), start, end,
    );
  }
  const length = writer.offset - payloadStart;
  if (lengthPrefix) {
    writer.view.setUint32(offset, length, true);
  }
  return length;
}
