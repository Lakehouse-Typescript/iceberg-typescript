export function compareUtf8(left: string, right: string): number {
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index++) {
    const a = left.charCodeAt(index);
    const b = right.charCodeAt(index);
    if (a !== b) {
      // Encoding handles supplementary characters and replaces lone surrogates.
      if (isSurrogate(a) || isSurrogate(b)) {
        return Buffer.compare(Buffer.from(left), Buffer.from(right));
      }
      return a < b ? -1 : 1;
    }
  }
  return Math.sign(left.length - right.length);
}

function isSurrogate(code: number): boolean {
  return code >= 0xd800 && code <= 0xdfff;
}
