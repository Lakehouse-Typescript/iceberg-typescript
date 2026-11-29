export function sameFileKeyMetadata(
  left?: Uint8Array | null,
  right?: Uint8Array | null,
): boolean {
  return left === right || (left == null
    ? right == null
    : right != null &&
      Buffer.from(left.buffer, left.byteOffset, left.byteLength).equals(right));
}
