import { bytesPerKibibyte } from '../units/bytes.js';

export const zstdMagic = 0xfd2f_b528;
export const maxZstdBlockSize = 128 * bytesPerKibibyte;

export enum ZstdBlockType {
  Raw = 0,
  RunLength = 1,
  Compressed = 2,
  Reserved = 3,
}
