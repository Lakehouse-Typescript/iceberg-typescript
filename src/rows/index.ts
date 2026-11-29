export type Row = Record<string, unknown>;
export type ReadonlyRow = Readonly<Row>;
export type ReadRowField = (row: Row, name: string) => unknown;
