export function utf8Length(value: string): number {
  let length = value.length;
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index);
    if (code < 0x80) {
      continue;
    }
    if (code < 0x800) {
      length++;
    } else {
      length += 2;
      const highSurrogate = (code & 0xfc00) === 0xd800;
      if (
        highSurrogate &&
        (value.charCodeAt(index + 1) & 0xfc00) === 0xdc00
      ) {
        index++;
      }
    }
  }
  return length;
}
