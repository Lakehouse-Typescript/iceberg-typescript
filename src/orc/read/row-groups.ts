import { IcebergError } from '../../errors.js';
import { orcBloomEntries, orcBloomHasher } from './bloom.js';
import type { OrcBloomFilter } from './bloom.js';
import type { StripeKeys } from './encryption.js';
import { Encoding, OrcKind, Stream } from '../schema.js';
import type { Calendar, OrcType } from '../schema.js';
import type { OrcStripePruning } from './statistics.js';
import { Proto } from '../wire.js';

export interface OrcStream {
  column: number;
  kind: Stream;
  key: number;
  offset: number;
  length: number;
}

export interface OrcStripeColumns {
  streams: OrcStream[];
  indexes: ReadonlyMap<number, OrcStream>;
  blooms: ReadonlyMap<number, readonly OrcStream[]>;
  encodings: Proto[];
  zone: string | undefined;
  encryption: StripeKeys | undefined;
}

export interface OrcStreamSeek {
  offset: number;
  length: number;
  decompressed: number;
  discard: number;
  bits: number;
  partial: boolean;
}

export interface OrcRowWindow {
  start: number;
  end: number;
  seek: Map<number, OrcStreamSeek>;
}

type PositionKind = 'raw' | 'rle' | 'bits';
type PositionLayout = readonly (readonly [Stream, PositionKind])[];

function dictionary(encoding: number): boolean {
  return encoding === Encoding.Dictionary || encoding === Encoding.DictionaryV2;
}

function positions(
  kind: OrcKind,
  encoding: number,
): PositionLayout | undefined {
  switch (kind) {
    case OrcKind.Boolean:
      return [[Stream.Data, 'bits']];
    case OrcKind.Byte:
    case OrcKind.Short:
    case OrcKind.Int:
    case OrcKind.Long:
    case OrcKind.Date:
      return [[Stream.Data, 'rle']];
    case OrcKind.Float:
    case OrcKind.Double:
      return [[Stream.Data, 'raw']];
    case OrcKind.String:
    case OrcKind.Varchar:
    case OrcKind.Char:
      if (dictionary(encoding)) {
        return [[Stream.Data, 'rle']];
      }
      return [
        [Stream.Data, 'raw'],
        [Stream.Length, 'rle'],
      ];
    case OrcKind.Binary:
    case OrcKind.Geography:
    case OrcKind.Geometry:
      return [
        [Stream.Data, 'raw'],
        [Stream.Length, 'rle'],
      ];
    case OrcKind.Decimal:
      return [
        [Stream.Data, 'raw'],
        [Stream.Secondary, 'rle'],
      ];
    case OrcKind.Timestamp:
    case OrcKind.TimestampInstant:
      return [
        [Stream.Data, 'rle'],
        [Stream.Secondary, 'rle'],
      ];
    case OrcKind.List:
    case OrcKind.Map:
      return [[Stream.Length, 'rle']];
    case OrcKind.Struct:
      return [];
  }
}

function isDictionary(stream: OrcStream, encoding: number): boolean {
  return (
    stream.kind === Stream.DictionaryData ||
    (stream.kind === Stream.Length && dictionary(encoding))
  );
}

function indexPositions(
  entry: Proto,
  group: number,
  expected: number,
): number[] {
  const values = entry.uints(1, 64);
  // Some writers omit the leading position when every stream starts at zero.
  if (!values.length && group === 0) {
    return Array<number>(expected).fill(0);
  }
  if (
    values.length !== expected ||
    (group === 0 && values.some((value) => value !== 0))
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC row index position');
  }
  return values;
}

function seekWindows(
  windows: readonly OrcRowWindow[],
  columnStreams: readonly OrcStream[],
  entries: readonly Proto[],
  fields: PositionLayout,
  stride: number,
  codec: number,
  blockSize: number,
): void {
  const compressed = codec !== 0;
  const byKind = new Map(columnStreams.map((stream) => [stream.kind, stream]));
  const layout: PositionLayout = byKind.has(Stream.Present)
    ? [[Stream.Present, 'bits'], ...fields]
    : fields;
  let width = 0;
  const slots = layout.map(([kind, comp]) => {
    const start = width;
    width +=
      (compressed ? 2 : 1) +
      (() => {
        if (comp === 'bits') {
          return 2;
        }
        if (comp === 'rle') {
          return 1;
        }
        return 0;
      })();
    return { stream: byKind.get(kind), start, comp };
  });
  if (slots.filter((slot) => slot.stream).length !== columnStreams.length) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported ORC row index layout',
    );
  }

  // A buffered RLE run can extend past the next group's recorded position.
  const overlap = compressed
    ? (2 + Math.floor(8191 / blockSize)) * (blockSize + 3)
    : 8192;
  function streamSeek(
    stream: OrcStream,
    start: number,
    comp: PositionLayout[number][1],
    first: readonly number[],
    next: readonly number[] | undefined,
  ): OrcStreamSeek {
    const offset = first[start];
    const decompressed = compressed ? first[start + 1] : 0;
    const extra = start + (compressed ? 2 : 1);
    const discard = comp === 'raw' ? 0 : first[extra];
    const bits = comp === 'bits' ? first[extra + 1] : 0;
    const nextOffset = next?.[start] ?? stream.length;
    if (
      offset === undefined ||
      decompressed === undefined ||
      discard === undefined ||
      bits === undefined ||
      offset > nextOffset ||
      nextOffset > stream.length ||
      decompressed > blockSize ||
      discard > 512 ||
      bits > 8 ||
      (offset === stream.length && (decompressed || discard || bits))
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid ORC row index position',
      );
    }
    const end = Math.min(stream.length, nextOffset + overlap);
    return {
      offset,
      length: end - offset,
      decompressed,
      discard,
      bits,
      partial: end !== stream.length,
    };
  }
  for (const window of windows) {
    const group = window.start / stride;
    const following = Math.ceil(window.end / stride);
    const entry = entries[group];
    const nextEntry = entries[following];
    if (!entry || (!nextEntry && following !== entries.length)) {
      throw new IcebergError('CORRUPT_DATA', 'Missing ORC row index entry');
    }
    const first = indexPositions(entry, group, width);
    const next = nextEntry && indexPositions(nextEntry, following, width);
    for (const { stream, start, comp } of slots) {
      if (!stream) {
        continue;
      }
      const seek = streamSeek(stream, start, comp, first, next);
      window.seek.set(stream.key, seek);
    }
  }
}

type IndexReads<T> = Generator<OrcStream, T, Buffer | undefined>;

function* readIndex(
  stream: OrcStream | undefined,
  groups: number,
): IndexReads<Proto[] | undefined> {
  if (!stream?.length) {
    return;
  }
  try {
    const bytes = yield stream;
    if (bytes) {
      const entries = new Proto(bytes).messages(1);
      if (entries.length === groups) {
        return entries;
      }
    }
  } catch {
    // An unreadable index leaves the normal stripe path available.
  }
}

interface IndexFormat {
  writer: number;
  writerVersion: number;
  calendar: Calendar;
  codec: number;
  blockSize: number;
}

function* readBlooms(
  pruning: OrcStripePruning,
  columns: OrcStripeColumns,
  types: readonly OrcType[],
  groups: number,
  format: IndexFormat,
): IndexReads<Map<number, (OrcBloomFilter | undefined)[]>> {
  const filters = new Map<number, (OrcBloomFilter | undefined)[]>();
  for (const [column, field] of pruning.bloomColumns(columns.encryption)) {
    if (typeof field.type !== 'string') {
      continue;
    }
    const streams = columns.blooms.get(column);
    if (!streams) {
      continue;
    }
    const type = types[column];
    const encoding = columns.encodings[column];
    if (!type || !encoding) {
      continue;
    }
    const byEncoding = streams.toSorted(
      (left, right) => right.kind - left.kind,
    );
    for (const stream of byEncoding) {
      if (!stream.length) {
        continue;
      }
      try {
        const hash = orcBloomHasher(
          type,
          field.type,
          stream.kind,
          encoding,
          format,
          columns.zone,
        );
        if (!hash) {
          continue;
        }
        const bytes = yield stream;
        if (!bytes) {
          continue;
        }
        const entries = orcBloomEntries(bytes, stream.kind, groups, hash);
        if (entries.some(Boolean)) {
          filters.set(field.id, entries);
          break;
        }
      } catch {
        // A missing or unreadable Bloom filter leaves the group eligible.
      }
    }
  }
  return filters;
}

function* seekSelectedColumns(
  windows: OrcRowWindow[],
  columns: OrcStripeColumns,
  types: readonly OrcType[],
  needed: ReadonlyMap<number, boolean>,
  indexes: Map<number, Proto[] | undefined>,
  groups: number,
  stride: number,
  format: IndexFormat,
): IndexReads<OrcRowWindow[] | undefined> {
  const selected = new Map<number, OrcStream[]>();
  for (const stream of columns.streams) {
    if (!stream.length || !needed.has(stream.column)) {
      continue;
    }
    const encoding = columns.encodings[stream.column];
    if (!encoding) {
      return;
    }
    if (isDictionary(stream, encoding.number(1))) {
      continue;
    }
    const streams = selected.get(stream.column) ?? [];
    streams.push(stream);
    selected.set(stream.column, streams);
  }
  for (const [column, streams] of selected) {
    if (!indexes.has(column)) {
      indexes.set(
        column,
        yield* readIndex(columns.indexes.get(column), groups),
      );
    }
    const entries = indexes.get(column);
    const encoding = columns.encodings[column]?.number(1);
    const kind = types[column]?.kind;
    if (
      !entries ||
      encoding === undefined ||
      encoding > Encoding.DictionaryV2 ||
      kind === undefined
    ) {
      return;
    }
    const layout = positions(kind, encoding);
    if (!layout) {
      return;
    }
    try {
      seekWindows(
        windows,
        streams,
        entries,
        layout,
        stride,
        format.codec,
        format.blockSize,
      );
    } catch {
      return;
    }
  }
  return windows;
}

export function* planOrcRowWindows(
  pruning: OrcStripePruning,
  rows: number,
  stride: number,
  columns: OrcStripeColumns,
  types: readonly OrcType[],
  needed: ReadonlyMap<number, boolean>,
  format: IndexFormat,
): IndexReads<OrcRowWindow[] | undefined> {
  if (
    stride <= 0 ||
    rows === 0 ||
    (rows <= stride &&
      (!columns.blooms.size || !pruning.predicate.bloomFieldIds?.size))
  ) {
    return;
  }
  const groups = Math.ceil(rows / stride);
  const indexes = new Map<number, Proto[] | undefined>();
  const stats = new Map<number, Proto[]>();
  for (const column of pruning.statisticColumns(columns.encryption)) {
    const entries = yield* readIndex(columns.indexes.get(column), groups);
    indexes.set(column, entries);
    if (entries) {
      stats.set(column, entries);
    }
  }
  const filtersWithoutStats = stats.size
    ? undefined
    : yield* readBlooms(pruning, columns, types, groups, format);
  if (filtersWithoutStats?.size === 0) {
    return;
  }
  const matching: number[] = [];
  const lookup = (group: number, column: number): Proto | undefined =>
    stats.get(column)?.[group]?.messages(2).at(-1);
  for (let group = 0; group < groups; group++) {
    const length = Math.min(stride, rows - group * stride);
    if (
      pruning.mightMatchRows(BigInt(length), (column) => lookup(group, column))
    ) {
      matching.push(group);
    }
  }
  if (!matching.length) {
    return [];
  }
  const filters =
    filtersWithoutStats ??
    (yield* readBlooms(pruning, columns, types, groups, format));
  const windows: OrcRowWindow[] = [];
  let selectedRows = 0;
  for (const group of matching) {
    const start = group * stride;
    const end = Math.min(rows, start + stride);
    if (
      filters.size &&
      !pruning.mightMatchRows(
        BigInt(end - start),
        (column) => lookup(group, column),
        (id, type, literal) =>
          filters.get(id)?.[group]?.mightContain(type, literal) ?? true,
      )
    ) {
      continue;
    }
    selectedRows += end - start;
    const previous = windows.at(-1);
    if (previous?.end === start) {
      previous.end = end;
    } else {
      windows.push({ start, end, seek: new Map<number, OrcStreamSeek>() });
    }
  }
  if (selectedRows === rows) {
    return;
  }
  if (!selectedRows) {
    return [];
  }

  return yield* seekSelectedColumns(
    windows, columns, types, needed, indexes, groups, stride, format,
  );
}
