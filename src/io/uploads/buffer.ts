/** Bounds the pending bytes of a staged upload to one chunk. */
export class UploadBuffer {
  private buffer = Buffer.alloc(0);
  private length = 0;

  constructor(
    private readonly size: number,
    private readonly keepLastChunk = false,
  ) {}

  async append(
    bytes: Uint8Array,
    send: (chunk: Uint8Array) => Promise<void>,
  ): Promise<void> {
    for (let offset = 0; offset < bytes.length;) {
      if (this.length === this.size) {
        await send(this.buffer);
        this.length = 0;
      }
      const remaining = bytes.length - offset;
      if (
        this.length === 0 &&
        remaining >= this.size &&
        (!this.keepLastChunk || remaining > this.size)
      ) {
        await send(bytes.subarray(offset, offset + this.size));
        offset += this.size;
        continue;
      }
      const count = Math.min(this.size - this.length, remaining);
      const needed = this.length + count;
      if (needed > this.buffer.length) {
        const next = Buffer.allocUnsafe(
          Math.min(this.size, Math.max(needed, this.buffer.length * 2, 4096)),
        );
        this.buffer.copy(next, 0, 0, this.length);
        this.buffer = next;
      }
      this.buffer.set(bytes.subarray(offset, offset + count), this.length);
      this.length = needed;
      offset += count;
    }
    if (this.length === this.size && !this.keepLastChunk) {
      await send(this.buffer);
      this.length = 0;
    }
  }

  take(): Uint8Array {
    const bytes = this.buffer.subarray(0, this.length);
    this.buffer = Buffer.alloc(0);
    this.length = 0;
    return bytes;
  }
}
