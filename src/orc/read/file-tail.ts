import {
  defaultOrcCompressionBlockBytes, orcAttribute, orcMagic, orcMagicText,
  orcSoftwareVersion,
} from '../constants.js';
import type { StripeEncryption, OrcEncryption } from './encryption.js';
import type { OrcType } from '../schema.js';
import { Calendar, OrcKind } from '../schema.js';
import { IcebergError } from '../../errors.js';
import { Proto, readOrcStream } from '../wire.js';
import type { OrcReadLimits, OrcStreamFormat } from '../read-limits.js';
import { orcEncryption, stripeEncryption } from './encryption.js';

export { orcMagic as MAGIC } from '../constants.js';

export interface StripeInfo {
  offset: number;
  streamLength: number;
  footerLength: number;
  count: number;
  encryption?: StripeEncryption;
}
export interface OrcTail extends OrcStreamFormat {
  types: OrcType[];
  stripes: StripeInfo[];
  rowCount: bigint;
  calendar: Calendar;
  writer: number;
  writerVersion: number;
  rowIndexStride: number;
  ownWriter?: boolean;
  encryption?: OrcEncryption;
  diskSizes?: (bigint | undefined)[];
}

export function orcTypeAt(types: readonly OrcType[], id: number): OrcType {
  const type = types[id];
  if (!type) {
    throw new IcebergError('CORRUPT_DATA', `Missing ORC type for column ${id}`);
  }
  return type;
}

export function orcFieldColumns(
  types: readonly OrcType[],
  parent: OrcType,
): Map<number, number> {
  const columns = new Map<number, number>();
  for (const child of parent.children) {
    const { fieldId } = orcTypeAt(types, child);
    if (fieldId === undefined) {
      continue;
    }
    if (columns.has(fieldId)) {
      throw new IcebergError(
        'CORRUPT_DATA', `Duplicate stored ORC field ID ${fieldId}`,
      );
    }
    columns.set(fieldId, child);
  }
  return columns;
}

function validateTypeTree(types: readonly OrcType[]): void {
  if (types[0]?.kind !== OrcKind.Struct) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC root type');
  }
  const pending = [0];
  const fieldIds = new Set<number>();
  let next = 0;
  while (pending.length) {
    const index = pending.pop();
    if (index !== next++) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC type tree');
    }
    const { kind, children, fieldId, attrs, names } = orcTypeAt(types, index);
    let arity = 0;
    if (kind === OrcKind.List) {
      arity = 1;
    } else if (kind === OrcKind.Map) {
      arity = 2;
    }
    if (kind !== OrcKind.Struct && kind !== OrcKind.Union &&
        children.length !== arity) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC type arity');
    }
    if (fieldId !== undefined) {
      if (fieldIds.has(fieldId)) {
        throw new IcebergError(
          'CORRUPT_DATA', `Duplicate stored ORC field ID ${fieldId}`,
        );
      }
      fieldIds.add(fieldId);
    }
    if (attrs.get(orcAttribute.structType) === 'VARIANT') {
      if (
        kind !== OrcKind.Struct || children.length !== 2 ||
        !names.includes('metadata') || !names.includes('value') ||
        children.some((child) => {
          const type = orcTypeAt(types, child);
          return type.kind !== OrcKind.Binary || type.fieldId !== undefined;
        })
      ) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC Variant fields');
      }
    }
    for (const child of children.toReversed()) {
      pending.push(child);
    }
  }
  if (next !== types.length) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC type tree');
  }
}

function stripeRows(stripe: Proto): bigint {
  const count = stripe.uint(5);
  if (count > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new IcebergError('DATA_SIZE_LIMIT', 'ORC stripe has too many rows');
  }
  return count;
}

export interface OrcLayout {
  codec: number;
  blockSize: number;
  footerOffset: number;
  footerLength: number;
  metadataOffset: number;
  stripesEnd: number;
  writerVersion: number;
}

export function orcLayout(tail: Buffer, fileLength: number): OrcLayout {
  const length = tail.at(-1);
  if (
    !length ||
    length >= tail.length ||
    fileLength - 1 - length < orcMagic.length
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC postscript length');
  }
  const psOffset = fileLength - 1 - length;
  const ps = new Proto(tail.subarray(-1 - length, -1));
  const magic = ps.text(8000);
  if (magic !== undefined && magic !== orcMagicText) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC postscript magic');
  }
  const version = ps.uints(4);
  const [major, minor] = version;
  if (
    version.length &&
    (version.length !== 2 || major !== 0 || (minor !== 11 && minor !== 12))
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported ORC version ${version.join('.')}`,
    );
  }
  const codec = ps.number(2);
  const blockSize = ps.number(3, defaultOrcCompressionBlockBytes);
  if (blockSize < 1 || blockSize > 0x7fffff) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid ORC compression block limit',
    );
  }
  const footerLength = ps.number(1);
  const footerOffset = psOffset - footerLength;
  const metadataOffset = footerOffset - ps.number(5);
  const stripesEnd = metadataOffset - ps.number(7);
  if (stripesEnd < orcMagic.length || !footerLength) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC footer offsets');
  }
  return {
    codec,
    blockSize,
    footerOffset,
    footerLength,
    metadataOffset,
    stripesEnd,
    writerVersion: ps.number(6),
  };
}

export function readTail(
  bytes: Buffer,
  layout: OrcLayout,
  inspect: boolean,
  pruneEncrypted: boolean,
  readLimits?: OrcReadLimits,
): OrcTail {
  const { codec, blockSize, stripesEnd } = layout;
  const format = { codec, blockSize, readLimits };
  const footer = new Proto(readOrcStream(bytes, format));
  const types = footer.messages(4).map((message): OrcType => {
    const attrs = new Map(
      message
        .messages(7)
        .map((attr) => [attr.text(1) ?? '', attr.text(2) ?? '']),
    );
    const field = attrs.get(orcAttribute.fieldId);
    const kind = message.number(1);
    const children = message.uints(2);
    const type: OrcType = { kind, children, names: message.texts(3), attrs };
    if (kind === OrcKind.Decimal) {
      type.precision = message.number(5);
      type.scale = message.number(6);
    }
    if (field !== undefined) {
      const id = Number(field);
      if (
        !/^\d+$/.test(field) ||
        !Number.isInteger(id) ||
        id < 1 ||
        id > 0x7fffffff
      ) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC Iceberg field ID');
      }
      type.fieldId = id;
    }
    if (
      kind === OrcKind.Struct &&
      (type.names.length !== children.length ||
        new Set(type.names).size !== type.names.length)
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC struct field names');
    }
    return type;
  });
  validateTypeTree(types);
  const encryption = orcEncryption(footer, types, inspect, pruneEncrypted);
  let previousEncryption: StripeEncryption | undefined;
  let position = 3;
  let rows = 0n;
  const stripes = footer.messages(3).map((stripe): StripeInfo => {
    const offset = stripe.number(1);
    const streamLength = stripe.number(2) + stripe.number(3);
    const footerLength = stripe.number(4);
    const rowCount = stripeRows(stripe);
    if (
      offset < position ||
      offset + streamLength + footerLength > stripesEnd ||
      !footerLength
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC stripe offsets');
    }
    position = offset + streamLength + footerLength;
    rows += rowCount;
    if (encryption) {
      previousEncryption = stripeEncryption(
        stripe,
        encryption,
        previousEncryption,
      );
    }
    return {
      offset,
      streamLength,
      footerLength,
      count: Number(rowCount),
      ...(previousEncryption && { encryption: previousEncryption }),
    };
  });
  if (rows !== footer.uint(6)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'ORC file row count does not match its stripes',
    );
  }
  // Iceberg writes epoch days directly, including when Java ORC labels the file
  // with its hybrid calendar default.
  const calendar = types.some((type) => type.fieldId !== undefined)
    ? Calendar.ProlepticGregorian
    : footer.number(11);
  const diskSizes = inspect
    ? footer
        .messages(7)
        .map((column) => (column.has(11) ? column.uint(11) : undefined))
    : undefined;
  if (diskSizes) {
    for (const { root, last } of encryption?.variants ?? []) {
      diskSizes.fill(undefined, root, last + 1);
    }
  }
  return {
    types,
    stripes,
    rowCount: rows,
    ...format,
    calendar,
    writer: footer.number(9),
    ownWriter: !footer.has(9) && footer.text(12) === orcSoftwareVersion,
    writerVersion: layout.writerVersion,
    rowIndexStride: footer.number(8),
    ...(encryption && { encryption }),
    ...(diskSizes && { diskSizes }),
  };
}

export function assertMagic(bytes: Buffer): void {
  if (!bytes.equals(orcMagic)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC file header');
  }
}
