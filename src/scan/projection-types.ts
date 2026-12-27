import type { ColumnReference } from '../metadata/schema/fields.js';
import type { Row } from '../rows/index.js';
import type { ScanMetadataRow } from './column-types.js';

type SplitPath<Path extends string> = Path extends
  `${infer Head}.${infer Tail}` ? [Head, ...SplitPath<Tail>] : [Path];

export type ColumnPath<TRow, Column> = Column extends readonly string[] ? Column
  : Column extends string ? Column extends keyof TRow ? [Column]
    : SplitPath<Column>
  : never;

type SelectionPaths<
  TRow,
  Columns extends readonly ColumnReference[],
> = ColumnPath<TRow, Columns[number]>;

type PathsAfter<Paths, Name extends string> = Paths extends
  readonly [infer Head extends string, ...infer Tail extends readonly string[]]
  ? Head extends Name ? Tail : never
  : never;

type PathsFor<Paths, Name extends string> = Paths extends
  readonly [infer Head extends string, ...infer Tail extends readonly string[]]
  ? Head extends Name ? Tail : never
  : never;

type ProjectObject<Value extends object, Paths> = {
  [Name in keyof Value as Name extends string
    ? [PathsFor<Paths, Name>] extends [never] ? never : Name
    : never]: Name extends string
      ? ProjectValue<Value[Name], PathsFor<Paths, Name>>
      : never;
};

type ProjectEntryArray<Value, Paths> =
  [PathsAfter<Paths, 'value'>] extends [never] ? Value
    : Value extends (readonly [infer Key, infer Item])[]
      ? (readonly [Key, ProjectValue<Item, PathsAfter<Paths, 'value'>>])[]
    : Value extends readonly (readonly [infer Key, infer Item])[]
      ? readonly (
        readonly [Key, ProjectValue<Item, PathsAfter<Paths, 'value'>>]
      )[]
    : Value;

type ProjectArray<Value extends readonly unknown[], Paths> =
  [PathsAfter<Paths, 'element'>] extends [never] ? Value
    : Value extends (infer Item)[]
      ? ProjectValue<Item, PathsAfter<Paths, 'element'>>[]
    : Value extends readonly (infer Item)[]
      ? readonly ProjectValue<Item, PathsAfter<Paths, 'element'>>[]
    : Value;

type ProjectValue<Value, Paths> = [] extends Paths ? Value
  : Value extends null | undefined ? Value
  : Value extends Map<infer Key, infer Item>
    ? [PathsAfter<Paths, 'value'>] extends [never] ? Value
      : Map<Key, ProjectValue<Item, PathsAfter<Paths, 'value'>>>
  : Value extends readonly (readonly [unknown, unknown])[]
    ? ProjectEntryArray<Value, Paths>
  : Value extends readonly unknown[] ? ProjectArray<Value, Paths>
  : Value extends object ? ProjectObject<Value, Paths>
  : Value;

type IsDynamicSelection<Columns extends readonly ColumnReference[]> =
  string extends Extract<Columns[number], string> ? true
    : string extends Extract<Columns[number], readonly string[]>[number]
      ? true
    : false;

/** Output row type inferred from a scan's selected column references. */
export type ProjectedRow<
  TRow extends object,
  Columns extends readonly ColumnReference[],
> = string extends keyof TRow ? Row
  : IsDynamicSelection<Columns> extends true ? Row
  : ProjectValue<
      TRow & Omit<ScanMetadataRow, keyof TRow>,
      SelectionPaths<TRow & Omit<ScanMetadataRow, keyof TRow>, Columns>
    >;
