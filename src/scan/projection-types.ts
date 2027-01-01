import type { ColumnReference } from '../metadata/schema/fields.js';
import type { Row } from '../rows/index.js';
import type { ScanMetadataRow } from './column-types.js';

type SplitPath<Path extends string> = Path extends
  `${infer Head}.${infer Tail}` ? [Head, ...SplitPath<Tail>] : [Path];

export type ColumnPath<TRow, Column> = Column extends readonly string[] ? Column
  : Column extends string ? Column extends keyof TRow ? [Column]
    : SplitPath<Column>
  : never;

// A single tuple position can choose one of several paths. Retain the
// common prefix, with [never] marking the point where selection may vary.
type SingleName<Name, All = Name> = Name extends string
  ? [All] extends [Name]
    ? Record<never, never> extends Record<Name, unknown> ? never : Name
    : never
  : never;

type CommonPath<Paths> = [Paths] extends [readonly []] ? []
  : [Exclude<Paths, readonly []>] extends [readonly [
    infer Head extends string, ...infer Tail extends readonly string[],
  ]] ? [SingleName<Head>] extends [never] ? [never]
    : [Head, ...CommonPath<Tail>]
  : [never];

type TupleKeys<Columns> = Extract<keyof Columns, `${number}`>;
// A variadic tuple only gives numeric keys to the fixed prefix.
type FixedSuffix<TRow, Columns extends readonly ColumnReference[]> =
  number extends Columns['length']
    ? [Columns] extends [readonly [
        ...infer Rest extends ColumnReference[], infer Last,
      ]] ? CommonPath<ColumnPath<TRow, Last>> | FixedSuffix<TRow, Rest>
      : never
    : never;

type FixedPaths<TRow, Columns extends readonly ColumnReference[]> = {
  [Index in TupleKeys<Columns>]: CommonPath<ColumnPath<TRow, Columns[Index]>>
}[TupleKeys<Columns>] | FixedSuffix<TRow, Columns>;

type PathsAfter<Paths, Name extends string> = Paths extends readonly [] ? []
  : Paths extends readonly [
      infer Head extends string, ...infer Tail extends readonly string[],
    ] ? Head extends Name ? Tail : never
  : never;

type Heads<Paths> = Paths extends readonly [infer Name, ...unknown[]]
  ? Name : never;

type SelectFields<Fields, Fixed> =
  Required<Pick<Fields, Extract<keyof Fields, Heads<Fixed>>>> &
  Partial<Omit<Fields, Extract<keyof Fields, Heads<Fixed>>>>;

type ProjectObject<Value extends object, Paths, Fixed> = SelectFields<{
  [Name in keyof Value as Name extends string
    ? [PathsAfter<Paths, Name>] extends [never] ? never : Name
    : never]: Name extends string
      ? ProjectChild<Required<Value>[Name], Paths, Fixed, Name>
      : never;
}, Fixed>;

// Once a parent is present, each possible path through it contributes at
// least its shared prefix, even if the top-level list has a dynamic length.
type ProjectChild<Value, Paths, Fixed, Name extends string> = ProjectValue<
  Value, PathsAfter<Paths, Name>,
  PathsAfter<Fixed, Name> | CommonPath<PathsAfter<Paths, Name>>
>;

type ProjectEntryArray<Value, Paths, Fixed> =
  [PathsAfter<Paths, 'value'>] extends [never] ? Value
    : Value extends (readonly [infer Key, infer Item])[]
      ? (readonly [Key, ProjectChild<Item, Paths, Fixed, 'value'>])[]
    : Value extends readonly (readonly [infer Key, infer Item])[]
      ? readonly (
        readonly [Key, ProjectChild<Item, Paths, Fixed, 'value'>]
      )[]
    : Value;

type ProjectArray<Value extends readonly unknown[], Paths, Fixed> =
  [PathsAfter<Paths, 'element'>] extends [never] ? Value
    : Value extends (infer Item)[]
      ? ProjectChild<Item, Paths, Fixed, 'element'>[]
    : Value extends readonly (infer Item)[]
      ? readonly ProjectChild<Item, Paths, Fixed, 'element'>[]
    : Value;

type ProjectValue<Value, Paths, Fixed> = [] extends Fixed ? Value
  : Value extends null | undefined ? Value
  : Value extends Map<infer Key, infer Item>
    ? [PathsAfter<Paths, 'value'>] extends [never] ? Value
      : Map<Key, ProjectChild<Item, Paths, Fixed, 'value'>>
  : Value extends readonly (readonly [unknown, unknown])[]
    ? ProjectEntryArray<Value, Paths, Fixed>
  : Value extends readonly unknown[] ? ProjectArray<Value, Paths, Fixed>
  : Value extends object ? ProjectObject<Value, Paths, Fixed>
  : Value;

type ScanRow<TRow> = TRow & Omit<ScanMetadataRow, keyof TRow>;

/** Output row type inferred from a scan's selected column references. */
export type ProjectedRow<
  TRow extends object,
  Columns extends readonly ColumnReference[],
> = string extends keyof TRow ? Row
  : string extends Extract<Columns[number], string> ? Row
  : string extends Extract<Columns[number], readonly string[]>[0] ? Row
  : ProjectObject<
      ScanRow<TRow>, ColumnPath<ScanRow<TRow>, Columns[number]>,
      FixedPaths<ScanRow<TRow>, Columns>
    >;
