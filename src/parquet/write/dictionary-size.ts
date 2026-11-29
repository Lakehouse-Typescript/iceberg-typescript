export function dictionaryWorthwhile(
  entries: number,
  present: number,
  dictionaryBytes: number,
  plainBytes: number,
): boolean {
  const indexBytes = Math.ceil((present * Math.ceil(Math.log2(entries))) / 8);
  return 2 * (dictionaryBytes + indexBytes) <= plainBytes;
}
