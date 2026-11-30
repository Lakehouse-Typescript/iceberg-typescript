export type Row<Fields extends object = Record<string, unknown>> = Fields;
export type ReadonlyRow<Fields extends object = Record<string, unknown>> =
  Readonly<Fields>;
export type RowStream<TRow extends object = Row, TReturn = unknown> =
  AsyncGenerator<TRow, TReturn, unknown>;
export type RowBatchStream<TRow extends object = Row> =
  AsyncGenerator<TRow[], void, unknown>;
export type ReadRowField<TRow extends object = Row> =
  (row: TRow, name: string) => unknown;
