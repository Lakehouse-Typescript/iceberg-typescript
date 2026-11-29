import { IcebergError } from '../../errors.js';
import { types } from 'node:util';
import type { Field, Schema } from '../../metadata/index.js';
import type { RewriteColumns } from '../../rows/batches.js';
import { copyWriteRow, copyWriteValue } from '../../write/copy-row.js';
import {
  normalizedValue, shapeWriter, wellFormed,
} from './flat-rows/shape-writer.js';
import type {
  FlatArrayRun, FlatColumn, PackedColumns, ShapeWriter,
} from './flat-rows/types.js';

export { reorderedInt32FieldSlots } from './flat-rows/shape-writer.js';

type PhysicalColumn = {
  field: FlatColumn['field'];
  data: unknown[] | Int32Array;
};

function isFlatField(field: Field): field is FlatColumn['field'] {
  switch (field.type) {
    case 'boolean':
    case 'int':
    case 'long':
    case 'float':
    case 'double':
    case 'string':
      return true;
    default:
      return false;
  }
}

function isPlainRecord(row: unknown): row is Record<string, unknown> {
  if (row === null || typeof row !== 'object' || types.isProxy(row)) {
    return false;
  }
  const prototype: unknown = Object.getPrototypeOf(row);
  return prototype === null || prototype === Object.prototype;
}

/**
 * An append buffer that owns scalar snapshots and can reuse them across
 * file-size retries.
 */
export class FlatParquetRows {
  private invalid?: Map<number, string>;
  private normalized = false;
  private fullyChecked = true;
  private readonly byName: Map<string, unknown[]>;
  private readonly shape: ShapeWriter | undefined;
  private packed: PackedColumns | undefined;
  private stringBytes = 0;
  length = 0;

  get bufferedBytes(): number {
    return this.length * this.columns.length * 8 + this.stringBytes;
  }

  get knownTextEstimate(): number | undefined {
    if (
      !this.normalized &&
      this.fullyChecked &&
      !this.invalid?.size &&
      String.prototype.isWellFormed === wellFormed
    ) {
      // Three bytes per UTF-16 unit bounds UTF-8, including surrogate pairs.
      return this.stringBytes * 1.5;
    }
  }

  private constructor(
    private readonly columns: FlatColumn[],
    private readonly capacity = 0,
    private packInts = false,
    private readonly sharePacked = false,
  ) {
    this.byName = new Map(columns.map(({ field, data }) => [field.name, data]));
    this.shape = shapeWriter(columns);
  }

  static supports(schema: Schema): boolean {
    return schema.fields.length > 0 && schema.fields.every(isFlatField);
  }

  static forSchema(
    schema: Schema,
    expectedRows = 0,
    sharePacked = false,
  ): FlatParquetRows | undefined {
    const { fields } = schema;
    if (!fields.length || !fields.every(isFlatField)) {
      return;
    }
    const capacity = fields.length <= 8 ? expectedRows : 0;
    const packed = fields.every(
      (field) => field.type === 'int' && field.required,
    );
    return new FlatParquetRows(
      fields.map((field) => ({
        field,
        data: new Array<unknown>(packed ? 0 : capacity),
      })),
      capacity,
      packed,
      sharePacked,
    );
  }

  private restoreArrays(length: number): void {
    if (!this.packed) {
      return;
    }
    for (const [index, source] of this.packed.entries()) {
      const target = this.columns[index]?.data;
      if (!target) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Missing Parquet column buffer',
        );
      }
      for (let row = 0; row < length; row++) {
        target[row] = source[row];
      }
    }
    this.packed = undefined;
    this.packInts = false;
  }

  private startPackedArray(capacity: number): void {
    if (
      this.packed ||
      !this.packInts ||
      !this.fullyChecked ||
      this.invalid?.size ||
      this.length >= capacity
    ) {
      return;
    }
    this.packed = this.columns.map(({ data }) => {
      const packed = this.allocateInts(capacity);
      // The existing rows passed the required INT32 checks.
      for (let row = 0; row < this.length; row++) {
        packed[row] = Number(data[row]);
      }
      data.length = 0;
      return packed;
    });
  }

  private allocateInts(length: number): Int32Array {
    return this.sharePacked
      ? new Int32Array(
          new SharedArrayBuffer(length * Int32Array.BYTES_PER_ELEMENT),
        )
      : new Int32Array(length);
  }

  push(row: Record<string, unknown>, reuse: boolean, knownPlain = false): void {
    this.restoreArrays(this.length);
    const index = this.length++;
    const plain = !reuse && (knownPlain || isPlainRecord(row));
    const snapshot = reuse || plain ? row : copyWriteRow(row);
    if (!snapshot || typeof snapshot !== 'object' || Array.isArray(snapshot)) {
      (this.invalid ??= new Map()).set(index, 'Expected object for row');
      return;
    }
    const keys = Object.keys(snapshot);
    const bytes = plain
      ? this.shape?.append(snapshot, keys, this.columns, index)
      : undefined;
    if (bytes !== undefined) {
      // A negative count leaves validation to the normal column pass.
      if (bytes < 0) {
        this.fullyChecked = false;
        this.stringBytes += -bytes - 1;
      } else {
        this.stringBytes += bytes;
      }
      return;
    }
    this.assignRow(snapshot, index, keys, plain);
  }

  private assignRow(
    snapshot: Record<string, unknown>,
    index: number,
    keys: readonly string[],
    plain: boolean,
  ): void {
    let integerRow =
      this.packInts && plain && keys.length === this.columns.length;
    for (const { data } of this.columns) {
      delete data[index];
    }
    let copies: Map<object, object> | undefined;
    let unknown: string | undefined;
    for (const key of keys) {
      if (!Object.hasOwn(snapshot, key)) {
        integerRow = false;
        continue;
      }
      let value = snapshot[key];
      if (plain) {
        const kind = typeof value;
        if (value !== null && kind === 'object') {
          // Objects cannot be valid flat values. Still snapshot their contents
          // and preserve getter order.
          copies ??= new Map([[snapshot, { __proto__: null }]]);
          value = copyWriteValue(value, copies);
        } else if (kind === 'function' || kind === 'symbol') {
          value = copyWriteValue(value);
        }
      }
      const data = this.byName.get(key);
      if (data) {
        if (integerRow && typeof value === 'number' && (value | 0) === value) {
          value |= 0;
        } else {
          integerRow = false;
        }
        data[index] = value;
        if (typeof value === 'string') {
          this.stringBytes += value.length * 2;
        }
      } else {
        integerRow = false;
        unknown ??= key;
      }
    }
    this.fullyChecked &&= integerRow;
    if (unknown !== undefined) {
      (this.invalid ??= new Map()).set(index, `Unknown field ${unknown}`);
    }
  }

  /** Appends values already captured and validated by the partition router. */
  pushInt32(values: Int32Array): void {
    // Small partitions are common. Reserve typed storage after the group starts
    // to grow.
    const initialRows = 256;
    if (this.length === initialRows) {
      this.startPackedArray(initialRows * 2);
    }
    let column = 0;
    const row = this.length++;
    if (this.packed) {
      if (row === this.packed[0]?.length) {
        this.packed = this.packed.map((data) => {
          const larger = this.allocateInts(data.length * 2);
          larger.set(data);
          return larger;
        });
      }
      for (const data of this.packed) {
        data[row] = values[column++] ?? 0;
      }
      return;
    }
    for (const { data } of this.columns) {
      data[row] = values[column++];
    }
  }

  pushScanned(row: Record<string, unknown>): void {
    this.restoreArrays(this.length);
    this.fullyChecked = false;
    const index = this.length++;
    for (const { field, data } of this.columns) {
      if (Object.hasOwn(row, field.name)) {
        const value = row[field.name];
        data[index] = value;
        if (typeof value === 'string') {
          this.stringBytes += value.length * 2;
        }
      } else {
        delete data[index];
      }
    }
  }

  appendArray(
    rows: object[],
    from: number,
    maxRows: number,
    maxBytes: number,
    immediate: (row: unknown) => boolean,
    signal?: AbortSignal,
  ): FlatArrayRun | undefined {
    if (!this.shape) {
      return;
    }
    // A final partial batch does not need the entire row capacity of a full
    // file.
    this.startPackedArray(
      Math.min(this.capacity, this.length + rows.length - from),
    );
    const run: FlatArrayRun = {
      next: from,
      length: this.length,
      fullyChecked: this.fullyChecked,
      stringBytes: this.stringBytes,
      full: false,
      stopped: false,
      immediate: false,
      source: undefined,
    };
    this.shape.readArray(
      rows,
      this.columns,
      run,
      maxRows,
      maxBytes,
      immediate,
      signal,
      this.packed,
      (length) => this.restoreArrays(length),
    );
    this.length = run.length;
    this.stringBytes = run.stringBytes;
    this.fullyChecked = run.fullyChecked;
    return run;
  }

  matchesColumns(names: readonly string[]): boolean {
    return (
      names.length === this.columns.length &&
      this.columns.every(({ field }, index) => field.name === names[index])
    );
  }

  appendColumns(source: RewriteColumns, count: number): void {
    this.restoreArrays(this.length);
    this.fullyChecked = false;
    const targets = this.columns.map(({ data }) => {
      data.length = this.length;
      return data;
    });
    source.appendTo(targets, count);
    for (const { field, data } of this.columns) {
      if (field.type !== 'string') {
        continue;
      }
      for (let index = this.length; index < this.length + count; index++) {
        const value = data[index];
        if (typeof value === 'string') {
          this.stringBytes += value.length * 2;
        }
      }
    }
    this.length += count;
  }

  /**
   * The partition router stores validated integers here and advances the row
   * count.
   */
  get writableIntegerColumns(): readonly Int32Array[] | undefined {
    return this.packed;
  }

  physicalColumns(): PhysicalColumn[] {
    const { packed } = this;
    if (packed) {
      return this.columns.map(({ field }, index) => {
        const data = packed[index];
        if (!data) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Missing packed Parquet column',
          );
        }
        return { field, data: data.subarray(0, this.length) };
      });
    }
    return this.arrayColumns();
  }

  private arrayColumns(): FlatColumn[] {
    if (this.normalized) {
      return this.columns;
    }
    // Trim reserved slots before applying defaults or handing columns to the
    // encoder.
    if (this.capacity) {
      for (const { data } of this.columns) {
        data.length = this.length;
      }
    }
    if (
      this.fullyChecked &&
      !this.invalid?.size &&
      String.prototype.isWellFormed === wellFormed
    ) {
      this.normalized = true;
      return this.columns;
    }
    if (this.shape && !this.invalid?.size) {
      this.shape.normalize(this.columns, this.length);
      this.normalized = true;
      return this.columns;
    }
    for (let index = 0; index < this.length; index++) {
      const failure = this.invalid?.get(index);
      if (failure !== undefined) {
        throw new IcebergError('INVALID_ARGUMENT', failure);
      }
      for (const { field, data } of this.columns) {
        data[index] = normalizedValue(field, data, index, data[index]);
      }
    }
    this.normalized = true;
    return this.columns;
  }

  slice(start: number, end: number): FlatParquetRows {
    const batch = this.packed
      ? new FlatParquetRows(
          this.columns.map(({ field }) => ({ field, data: [] })),
        )
      : new FlatParquetRows(
          this.arrayColumns().map(({ field, data }) => ({
            field,
            data: data.slice(start, end),
          })),
        );
    // File sizing borrows these columns while the input remains unchanged.
    if (this.packed) {
      batch.packed = this.packed.map((data) => data.subarray(start, end));
    }
    batch.length = end - start;
    batch.normalized = true;
    return batch;
  }

  clear(reserveNextBuffer: boolean): void {
    const capacity = reserveNextBuffer && !this.packInts ? this.capacity : 0;
    this.packed = undefined;
    for (const { field, data } of this.columns) {
      // The next row overwrites or deletes each slot. Release variable-width
      // values now.
      if (!capacity || (field.type !== 'int' && field.type !== 'boolean')) {
        data.length = 0;
      }
      if (capacity) {
        data.length = capacity;
      }
    }
    this.invalid?.clear();
    this.length = 0;
    this.stringBytes = 0;
    this.normalized = false;
    this.fullyChecked = true;
  }

  column(name: string): readonly unknown[] | Int32Array {
    if (this.packed) {
      const index = this.columns.findIndex(({ field }) => field.name === name);
      const data = this.packed[index];
      if (!data) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Unknown Parquet column ${name}`,
        );
      }
      return data.subarray(0, this.length);
    }
    this.arrayColumns();
    const column = this.byName.get(name);
    if (!column) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown Parquet column ${name}`,
      );
    }
    return column;
  }
}
