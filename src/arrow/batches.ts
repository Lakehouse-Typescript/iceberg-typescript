import { Data } from 'apache-arrow/data';
import { RecordBatch } from 'apache-arrow/recordbatch';
import { Int32 } from 'apache-arrow/type';
import { IcebergError } from '../errors.js';
import type { NativeColumnBatch } from '../scan/output.js';
import { arrowData } from './data.js';
import type { ArrowBatch, ArrowValueType, scanArrowLayout } from './schema.js';

function intData(
  type: ArrowValueType,
  values: Int32Array,
): Data<ArrowValueType> {
  return new Data(type, 0, values.length, 0, [
    undefined,
    values,
    new Uint8Array(0),
  ]);
}

export function arrowBatchWriter(
  { fields, outputSchema, struct }: ReturnType<typeof scanArrowLayout>,
  signal?: AbortSignal,
) {
  const field = fields.length === 1 ? fields[0] : undefined;
  const singleInt =
    field && !field.nullable && field.type instanceof Int32 ? field : undefined;
  const requiredInts =
    fields.length > 0 &&
    fields.every((field) => !field.nullable && field.type instanceof Int32);

  function general(batch: NativeColumnBatch): ArrowBatch {
    const children = fields.map((field) => {
      const values = batch.rowCount ? batch.columns[field.name] : [];
      if (values?.length !== batch.rowCount) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing Arrow batch values for ${field.name}`,
        );
      }
      return arrowData(field, values, signal);
    });
    return recordBatch(batch.rowCount, children);
  }

  function recordBatch(
    length: number,
    children: Data<ArrowValueType>[],
  ): ArrowBatch {
    return new RecordBatch(
      outputSchema,
      new Data(struct, 0, length, 0, undefined, children),
    );
  }

  let convert = general;
  if (singleInt) {
    convert = (batch) => {
      const values = batch.columns[singleInt.name];
      if (!(values instanceof Int32Array) || values.length !== batch.rowCount) {
        return general(batch);
      }
      signal?.throwIfAborted();
      return recordBatch(values.length, [
        intData(singleInt.type, values),
      ]);
    };
  } else if (requiredInts) {
    convert = (batch) => {
      const children: Data<ArrowValueType>[] = [];
      for (const field of fields) {
        const values = batch.columns[field.name];
        if (
          !(values instanceof Int32Array) ||
          values.length !== batch.rowCount
        ) {
          return general(batch);
        }
        children.push(intData(field.type, values));
      }
      signal?.throwIfAborted();
      return recordBatch(batch.rowCount, children);
    };
  }

  function direct(
    arrays: readonly Int32Array[],
    owned: readonly Int32Array[] | undefined,
    offset: number,
    batchSize: number,
  ): ArrowBatch {
    signal?.throwIfAborted();
    const children = fields.map((field, index) => {
      const input = arrays[index];
      if (!input) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing Arrow batch values for ${field.name}`,
        );
      }
      const values =
        owned?.[index] ??
        new Int32Array(input.subarray(offset, offset + batchSize));
      return intData(field.type, values);
    });
    return recordBatch(batchSize, children);
  }

  return { requiredInts, convert, direct };
}
