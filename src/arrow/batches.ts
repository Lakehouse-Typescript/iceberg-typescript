import { requiredIndexedValue, requiredValue } from '../required-value.js';
import { RecordBatch, type Vector } from 'arrow-typescript';
import { column } from './buffers.js';
import type { NativeColumnBatch } from '../scan/output/index.js';
import { arrowDataWriter } from './data.js';
import type { ArrowBatch, scanArrowLayout } from './schema.js';

function intData(values: Int32Array) {
  return column('int32', { length: values.length, nullCount: 0 }, values);
}

export function arrowBatchWriter(
  { fields, outputSchema, dictionary }: ReturnType<typeof scanArrowLayout>,
  signal?: AbortSignal,
) {
  const fieldNames = fields.map(({ name }) => name);
  const fieldWriters = fields.map((field) =>
    arrowDataWriter(field, dictionary && field.type === 'utf8'),
  );
  const field = fields.length === 1 ? fields[0] : undefined;
  const singleInt =
    field && !field.nullable && field.type === 'int32' ? field : undefined;
  const requiredInts =
    fields.length > 0 &&
    fields.every((field) => !field.nullable && field.type === 'int32');

  function general(batch: NativeColumnBatch): ArrowBatch {
    const children = new Array<Vector>(fields.length);
    for (let index = 0; index < fields.length; index++) {
      const name = requiredIndexedValue(
        fieldNames, index, 'Arrow field name',
      );
      const values = batch.rowCount ? requiredValue(
        batch.columns[name],
        'Arrow batch values for ' + name,
      ) : [];
      const writer = requiredIndexedValue(
        fieldWriters, index, 'Arrow field writer',
      );
      children[index] = writer(values, signal);
    }
    return recordBatch(batch.rowCount, children);
  }

  function recordBatch(
    length: number,
    children: Vector[],
  ): ArrowBatch {
    // Separate batch metadata so consumers can transfer or edit a batch.
    return new RecordBatch({
      fields: fields.map((item) => ({
        ...item, metadata: { ...item.metadata },
      })),
      metadata: { ...outputSchema.metadata },
    }, children, length);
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
        intData(values),
      ]);
    };
  } else if (requiredInts) {
    convert = (batch) => {
      const children: Vector[] = [];
      for (const field of fields) {
        const values = batch.columns[field.name];
        if (
          !(values instanceof Int32Array) ||
          values.length !== batch.rowCount
        ) {
          return general(batch);
        }
        children.push(intData(values));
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
    if (singleInt) {
      const input = requiredValue(
        arrays[0], 'Arrow integer input for ' + singleInt.name,
      );
      const values = owned?.[0] ?? new Int32Array(
        input.subarray(offset, offset + batchSize),
      );
      return recordBatch(batchSize, [intData(values)]);
    }
    const children = fields.map((field, index) => {
      const input = requiredValue(
        arrays[index],
        'Arrow integer input for ' + field.name,
      );
      const values =
        owned?.[index] ??
        new Int32Array(input.subarray(offset, offset + batchSize));
      return intData(values);
    });
    return recordBatch(batchSize, children);
  }

  return { requiredInts, convert, direct };
}
