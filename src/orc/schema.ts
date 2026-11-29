import type { Proto } from './wire.js';

export enum OrcKind {
  Boolean,
  Byte,
  Short,
  Int,
  Long,
  Float,
  Double,
  String,
  Binary,
  Timestamp,
  List,
  Map,
  Struct,
  Union,
  Decimal,
  Date,
  Varchar,
  Char,
  TimestampInstant,
  Geometry,
  Geography,
}

export enum Stream {
  Present,
  Data,
  Length,
  DictionaryData,
  DictionaryCount,
  Secondary,
  RowIndex,
  BloomFilter,
  BloomFilterUtf8,
  EncryptedIndex,
  EncryptedData,
  StripeStatistics = 100,
  FileStatistics = 101,
}
export enum Encoding {
  Direct,
  Dictionary,
  DirectV2,
  DictionaryV2,
}
export enum Calendar {
  Unknown,
  JulianGregorian,
  ProlepticGregorian,
}

export function streamKey(column: number, stream: number): number {
  return column * 16 + stream;
}

export interface OrcType {
  kind: OrcKind;
  children: number[];
  names: string[];
  attrs: Map<string, string>;
  fieldId?: number;
  precision?: number;
  scale?: number;
}

export function streamDescriptor(stream: Proto) {
  return {
    kind: stream.number(1),
    column: stream.number(2),
    length: stream.number(3),
  };
}

export function julianToGregorian(day: number, calendar: Calendar): number {
  if (calendar === Calendar.ProlepticGregorian || day >= -141427) {
    return day;
  }
  const c = day + 2440588 + 32082;
  const years = Math.floor((4 * c + 3) / 1461);
  const dayOfYear = c - Math.floor((1461 * years) / 4);
  const months = Math.floor((5 * dayOfYear + 2) / 153);
  const date = dayOfYear - Math.floor((153 * months + 2) / 5) + 1;
  const month = months + 3 - 12 * Math.floor(months / 10);
  const year = years - 4800 + Math.floor(months / 10) - Number(month <= 2);
  const era = Math.floor(year / 400);
  const yearOfEra = year - era * 400;
  const ordinal =
    Math.floor((153 * (month > 2 ? month - 3 : month + 9) + 2) / 5) + date - 1;
  return (
    era * 146097 +
    365 * yearOfEra +
    Math.floor(yearOfEra / 4) -
    Math.floor(yearOfEra / 100) +
    ordinal -
    719468
  );
}
