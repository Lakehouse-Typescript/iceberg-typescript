import type { Row } from '../../../rows/index.js';
import type { Field } from '../../../metadata/index.js';

type FlatType = 'boolean' | 'int' | 'long' | 'float' | 'double' | 'string'
  | `decimal(${number},${number})` | `decimal(${number}, ${number})`;
export type FlatColumn = { field: Field & { type: FlatType }; data: unknown[] };
export type PackedColumns = Int32Array[];
export interface ShapeWriter {
  append(
    row: Row,
    keys: readonly string[],
    columns: readonly FlatColumn[],
    index: number,
  ): number | undefined;
  normalize(columns: readonly FlatColumn[], length: number): void;
  readArray(
    rows: object[],
    columns: readonly FlatColumn[],
    run: FlatArrayRun,
    maxRows: number,
    maxBytes: number,
    immediate: (row: unknown) => boolean,
    signal: AbortSignal | undefined,
    packed: PackedColumns | undefined,
    restore: (length: number) => void,
  ): void;
}
export interface FlatArrayRun {
  next: number;
  length: number;
  stringBytes: number;
  fullyChecked: boolean;
  full: boolean;
  stopped: boolean;
  immediate: boolean;
  source: object | undefined;
  failed?: {
    row: Row;
    position: number;
    order?: readonly number[];
    own: boolean;
    value: unknown;
  };
}
