export function randomUuid(): string {
  return globalThis.crypto.randomUUID();
}

export function randomBytes(length: number): Buffer<ArrayBuffer> {
  const result = Buffer.allocUnsafe(length);
  for (let offset = 0; offset < length; offset += 65_536) {
    globalThis.crypto.getRandomValues(result.subarray(offset, offset + 65_536));
  }
  return result;
}
