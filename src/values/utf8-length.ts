export function utf8Length(value: string): number {
  return Buffer.byteLength(value, 'utf8');
}
