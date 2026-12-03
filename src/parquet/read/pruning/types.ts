import type { ParquetBloomReader } from '../encoding/bloom.js';
import type { ParquetDictionaryReader } from '../../dictionary.js';
import type { Primitive } from '../../../metadata/index.js';
import type { ParquetReadProjection } from '../../../io/read/projection.js';
import type { RowGroup, SchemaTree } from '../../types.js';
import type { ParquetVariantField } from '../projection/variant-pruning.js';

export interface ParquetMembership {
  bloom: ParquetBloomReader;
  dictionary: ParquetDictionaryReader;
  rememberDictionary?(offset: number, bytes: Uint8Array): void;
  valueDictionaries?: {
    get(
      type: 'int' | 'string',
      group: number,
      column: number,
    ): ReadonlySet<string | number> | undefined;
    remember(
      type: 'int' | 'string',
      group: number,
      column: number,
      values: ReadonlySet<string | number>,
    ): void;
  };
}

export type PrunablePrimitive = Exclude<Primitive, 'variant'>;
export type ParquetReadPruning =
  NonNullable<ParquetReadProjection['parquetPruning']>;
export type ParquetMatch = 'none' | 'some' | 'all';
export type ParquetGroupMatcher = (
  group: RowGroup,
  ordinal: number,
  length: number,
) => Promise<ParquetMatch>;

export interface PruningColumn {
  node: SchemaTree;
  id: number;
  type: PrunablePrimitive;
  order: boolean | undefined;
  geospatial?: true;
}

export interface PruningFields {
  columns: ReadonlyMap<string, PruningColumn>;
  variants: readonly ParquetVariantField[];
}

export interface MissingParquetColumn {
  id: number;
  isNull: boolean;
  isNaN: boolean;
  nullableParent: boolean;
  bound?: Uint8Array;
}
