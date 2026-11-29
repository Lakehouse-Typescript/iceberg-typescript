import { PageHeaderField } from '../thrift-fields.js';
import { crc32 } from 'node:zlib';
import { IcebergError } from '../../errors.js';
import { compactStruct, readCompactStruct } from '../thrift.js';
import {
  Module, moduleAAD, openCtrPage, pageLayout, reader, unframe,
} from './modules.js';
import type { CryptoContext } from './modules.js';
import { parquetPageSizes } from '../read/limits.js';
import type { ParquetPageLimits } from '../read/limits.js';

export function openColumnPage(
  input: Buffer,
  position: number,
  context: CryptoContext,
  rowGroup: number,
  column: number,
  ordinal: number | undefined,
  ctr: boolean,
  pageLimits?: ParquetPageLimits,
) {
  const dictionary = ordinal === undefined;
  if (input.length - position < 4) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing encrypted Parquet page header',
    );
  }
  const headerEnd = position + 4 + input.readUInt32LE(position);
  if (headerEnd > input.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Truncated encrypted Parquet page header',
    );
  }
  const aad = moduleAAD(
    context,
    dictionary ? Module.DictionaryHeader : Module.DataHeader,
    rowGroup,
    column,
    ordinal,
  );
  const compact = reader(
    unframe(input.subarray(position, headerEnd), context, aad),
  );
  const header = readCompactStruct(compact);
  const trailing = new Uint8Array(
    compact.view.buffer,
    compact.view.byteOffset + compact.offset,
    compact.view.byteLength - compact.offset,
  );
  // parquet-java encrypts the Thrift backing buffer, including its unused zero
  // bytes.
  if (trailing.some((value) => value !== 0)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Invalid encrypted Parquet page header',
    );
  }

  const { levels, size } = pageLayout(
    header,
    dictionary,
    input.length - headerEnd,
  );
  if (pageLimits) {
    parquetPageSizes(header, pageLimits);
  }
  const end = headerEnd + size;
  const body = input.subarray(headerEnd, end);
  if (
    header[PageHeaderField.crc] !== undefined &&
    (crc32(body) | 0) !== header[PageHeaderField.crc]
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Parquet page checksum mismatch');
  }
  const payload = body.subarray(levels);
  const plaintext = ctr
    ? openCtrPage(payload, context)
    : unframe(
        payload,
        context,
        moduleAAD(
          context,
          dictionary ? Module.Dictionary : Module.Data,
          rowGroup,
          column,
          ordinal,
        ),
      );
  header[PageHeaderField.compressedPageSize] = levels + plaintext.length;
  delete header[PageHeaderField.crc];
  return {
    parts: [compactStruct(header), body.subarray(0, levels), plaintext],
    end,
  };
}

export function openColumn(
  input: Buffer,
  context: CryptoContext,
  rowGroup: number,
  column: number,
  hasDictionary: boolean,
  ctr: boolean,
  pageLimits?: ParquetPageLimits,
  retainParts?: (parts: readonly Uint8Array[]) => void,
) {
  const parts: Uint8Array[] = [];
  let position = 0;
  let dataOffset = 0;
  let page = 0;
  while (position < input.length) {
    const dictionary = position === 0 && hasDictionary;
    const ordinal = dictionary ? undefined : page++;
    const opened = openColumnPage(
      input,
      position,
      context,
      rowGroup,
      column,
      ordinal,
      ctr,
      pageLimits,
    );
    retainParts?.(opened.parts);
    parts.push(...opened.parts);
    if (dictionary) {
      dataOffset = opened.parts.reduce((size, part) => size + part.length, 0);
    }
    position = opened.end;
  }
  if (page === 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Parquet column is missing a data page',
    );
  }
  return { bytes: Buffer.concat(parts), dataOffset };
}
