import type { DecodedArray, ParquetType } from '../../types.js';
import type { ColumnEncoder, PageColumnIndex } from '../types.js';
import { parquetStatistic } from '../values.js';
import {
  booleanBounds, Bounds, compare, floatingBounds, int32Bounds,
} from './bounds.js';
import type { ColumnEncoding, EncodedPage } from './encoding.js';
import type { PageSpan } from './pages.js';
import { asciiBounds } from './variable-width.js';
import { ambiguousUuidBounds } from '../../../values/conversion.js';

type ColumnIndex = PageColumnIndex & { null_counts: bigint[] };

export class ColumnStatistics {
  private readonly bounds = new Bounds();
  private readonly floating: boolean;
  private dictionaryPages: Uint32Array | undefined;
  private index: ColumnIndex | undefined;
  private previous: Bounds | undefined;
  private ascending = true;
  private descending = true;

  constructor(
    private readonly column: ColumnEncoder,
    private readonly type: ParquetType,
    private readonly values: DecodedArray,
    private readonly encoding: ColumnEncoding,
  ) {
    this.floating = type === 'FLOAT' || type === 'DOUBLE';
  }

  beginPage(): Bounds | undefined {
    return this.column.stats ? new Bounds() : undefined;
  }

  private startIndex({ start, end }: PageSpan): void {
    if (
      start === 0 && end < this.encoding.encoded.length &&
      this.column.columnIndex
    ) {
      this.index = {
        null_pages: [],
        min_values: [],
        max_values: [],
        boundary_order: 'UNORDERED',
        null_counts: [],
        ...(this.floating && { nan_counts: [] }),
      };
    }
  }

  private dictionaryBounds(
    { start, end }: PageSpan,
    page: Bounds,
    dictionary: DecodedArray,
    indexes: ArrayLike<number>,
    pageNumber: number,
  ): void {
    const { input, encoded } = this.encoding;
    if (start === 0 && end === encoded.length) {
      for (const value of dictionary) {
        page.add(value);
      }
      return;
    }
    if (input instanceof Int32Array) {
      int32Bounds(input, start, end, page);
      return;
    }
    // Visit each dictionary value once per page. Page numbers avoid clearing
    // the array between pages.
    const seen = (this.dictionaryPages ??= new Uint32Array(dictionary.length));
    let missing = dictionary.length;
    for (let row = start; row < end; row++) {
      const entry = indexes[row];
      if (entry === undefined || entry < 0 || seen[entry] === pageNumber) {
        continue;
      }
      seen[entry] = pageNumber;
      page.add(dictionary[entry]);
      if (--missing === 0) {
        break;
      }
    }
  }

  private pageBounds(
    page: Bounds,
    span: PageSpan,
    { adaptiveBounds, asciiDelta }: EncodedPage,
    nullCount: number,
    pageNumber: number,
  ): void {
    const { start, end } = span;
    const {
      constant, decimal, encoded, indexes, physicalDictionary, plainBinary,
      preparedUtf8,
    } = this.encoding;
    if (adaptiveBounds) {
      [page.lower, page.upper] = adaptiveBounds;
    } else if (asciiDelta) {
      asciiBounds(asciiDelta.values, start, end, nullCount, page);
    } else if (constant !== undefined) {
      page.add(constant);
    } else if (physicalDictionary && indexes && !this.floating && !decimal) {
      page.nulls = nullCount;
      this.dictionaryBounds(
        span, page, physicalDictionary, indexes, pageNumber,
      );
    } else if (this.type === 'INT32' && !indexes && !decimal) {
      int32Bounds(encoded, start, end, page);
    } else if (this.floating && !physicalDictionary && !decimal) {
      floatingBounds(encoded, span, page);
    } else if (this.type === 'BOOLEAN') {
      booleanBounds(encoded, span, page);
    } else if (!preparedUtf8 && !plainBinary) {
      for (let i = start; i < end; i++) {
        // Decimal byte arrays have signed numeric order. Compare the unscaled
        // integers.
        let value: unknown;
        if (decimal) {
          value = this.values[i];
        } else if (physicalDictionary) {
          value = physicalDictionary[indexes?.[i] ?? -1];
        } else {
          value = encoded[i];
        }
        page.add(value);
      }
    }
  }

  recordPage(
    page: Bounds,
    span: PageSpan,
    encoded: EncodedPage,
    nullCount: number,
    pageNumber: number,
  ): void {
    this.startIndex(span);
    this.pageBounds(page, span, encoded, nullCount, pageNumber);
    this.bounds.merge(page);
    const { index } = this;
    if (!index) {
      return;
    }
    const { element, statisticsTruncateLength } = this.column;
    const summary = page.statistics(this.floating);
    const nullPage = page.nulls === span.end - span.start;
    const min = parquetStatistic(
      element, summary.min_value, false, statisticsTruncateLength,
    ).bytes;
    const max = parquetStatistic(
      element, summary.max_value, true, statisticsTruncateLength,
    ).bytes;
    if (!nullPage && (!min || !max)) {
      this.index = undefined;
      return;
    }
    index.null_pages.push(nullPage);
    index.min_values.push(min ?? new Uint8Array());
    index.max_values.push(max ?? new Uint8Array());
    index.null_counts.push(summary.null_count);
    if (summary.nan_count !== undefined) {
      index.nan_counts?.push(summary.nan_count);
    }
    if (page.lower !== undefined && page.upper !== undefined) {
      const { previous } = this;
      if (previous?.lower !== undefined && previous.upper !== undefined) {
        const low = compare(previous.lower, page.lower);
        const high = compare(previous.upper, page.upper);
        this.ascending &&= low <= 0 && high <= 0;
        this.descending &&= low >= 0 && high >= 0;
      }
      this.previous = page;
    }
  }

  columnIndex(): ColumnIndex | undefined {
    const { index } = this;
    if (index && this.omitUuidBounds()) {
      return;
    }
    if (index && this.ascending) {
      index.boundary_order = 'ASCENDING';
    } else if (index && this.descending) {
      index.boundary_order = 'DESCENDING';
    }
    return index;
  }

  statistics() {
    const stats = this.bounds.statistics(this.floating);
    return this.omitUuidBounds() ? { null_count: stats.null_count } : stats;
  }

  private omitUuidBounds(): boolean {
    const { lower, upper } = this.bounds;
    return this.column.element.logical_type?.type === 'UUID' &&
      ambiguousUuidBounds(
        lower instanceof Uint8Array ? lower : undefined,
        upper instanceof Uint8Array ? upper : undefined,
      );
  }
}
