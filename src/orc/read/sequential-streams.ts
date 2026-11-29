import { IcebergError } from '../../errors.js';
import { Bytes } from '../wire.js';
import { readV1, readV2 } from './integer-rle.js';

class RunStream<T> {
  private values: T[] = [];
  private offset = 0;

  constructor(private readonly nextRun: () => T[]) {}

  read(count: number): T[] {
    const output: T[] = [];
    while (output.length < count) {
      if (this.offset === this.values.length) {
        this.values = this.nextRun();
        this.offset = 0;
      }
      const end = Math.min(
        this.values.length, this.offset + count - output.length,
      );
      output.push(...this.values.slice(this.offset, end));
      this.offset = end;
    }
    return output;
  }

  get remaining(): boolean {
    return this.offset < this.values.length;
  }
}

function byteRun(source: Bytes): number[] {
  const control = source.byte();
  return control < 128
    ? Array<number>(control + 3).fill(source.byte())
    : Array.from(source.take(256 - control));
}

export class SequentialOrcStreams {
  private readonly sources = new Map<number, Bytes>();
  private readonly byteRuns = new Map<number, RunStream<number>>();
  private readonly intRuns = new Map<number, RunStream<bigint>>();
  private readonly numberRuns = new Map<number, RunStream<number>>();
  private readonly pendingBits =
    new Map<number, { byte: number; bits: number }>();

  constructor(private readonly decompress: (key: number) => Buffer) {}

  raw(key: number): Bytes {
    let stream = this.sources.get(key);
    if (!stream) {
      stream = new Bytes(this.decompress(key));
      this.sources.set(key, stream);
    }
    return stream;
  }

  private runs<T>(
    key: number,
    streams: Map<number, RunStream<T>>,
    read: (stream: Bytes) => T[],
  ): RunStream<T> {
    let stream = streams.get(key);
    if (!stream) {
      const source = this.raw(key);
      stream = new RunStream(() => read(source));
      streams.set(key, stream);
    }
    return stream;
  }

  bytes(key: number, count: number): number[] {
    return this.runs(key, this.byteRuns, byteRun).read(count);
  }

  bits(key: number, count: number): boolean[] {
    const pending = this.pendingBits.get(key);
    const consumed = pending ? 8 - pending.bits : 0;
    const length = Math.ceil((count + consumed) / 8);
    const bytes = this.bytes(key, length - Number(pending !== undefined));
    if (pending) {
      bytes.unshift(pending.byte);
    }
    const output = new Array<boolean>(count);
    let position = consumed;
    for (let index = 0; index < count; index++, position++) {
      output[index] =
        ((bytes[position >>> 3] ?? 0) & (128 >> (position & 7))) !== 0;
    }
    const bits = (length * 8) - position;
    if (bits) {
      this.pendingBits.set(key, { byte: bytes[length - 1] ?? 0, bits });
    } else {
      this.pendingBits.delete(key);
    }
    return output;
  }

  integers(key: number, count: number, signed: boolean, v2: boolean): bigint[] {
    return this.runs(key, this.intRuns, (source) => {
      const control = source.byte();
      return v2
        ? readV2(source, control, signed)
        : readV1(source, control, signed);
    }).read(count);
  }

  numbers(key: number, count: number, signed: boolean, v2: boolean): number[] {
    return this.runs(key, this.numberRuns, (source) => {
      const control = source.byte();
      return v2
        ? readV2(source, control, signed, true)
        : readV1(source, control, signed).map(Number);
    }).read(count);
  }

  finish(): void {
    for (const source of this.sources.values()) {
      if (source.remaining) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Unexpected data after ORC stream',
        );
      }
    }
    for (const runs of [this.byteRuns, this.intRuns, this.numberRuns]) {
      for (const stream of runs.values()) {
        if (stream.remaining) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'ORC run exceeds expected values',
          );
        }
      }
    }
  }
}
