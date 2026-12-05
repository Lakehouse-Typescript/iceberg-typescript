import assert from 'node:assert/strict';
import test from 'node:test';
import { s3ReadOperations } from '../../dist/io/s3/read.js';

class GetObjectCommand {
  constructor(input) {
    this.input = input;
  }
}

class HeadObjectCommand {
  constructor(input) {
    this.input = input;
  }
}

const location = 's3://warehouse/events/data.parquet';

function operations(send) {
  return s3ReadOperations(
    { GetObjectCommand, HeadObjectCommand },
    { send },
    (signal) => signal && { abortSignal: signal },
  );
}

function body(bytes, cancel = async () => {}) {
  return {
    async transformToByteArray() {
      return Uint8Array.from(bytes);
    },
    transformToWebStream() {
      return { cancel };
    },
  };
}

function streamBody(chunks, { close = true, onCancel = () => {} } = {}) {
  return {
    transformToWebStream() {
      return new ReadableStream({
        start(controller) {
          for (const chunk of chunks) {
            controller.enqueue(chunk);
          }
          if (close) {
            controller.close();
          }
        },
        cancel: onCancel,
      });
    },
  };
}

test('reads objects and validates ranged responses and content lengths',
  async () => {
    let output = { Body: body([1, 2, 3]) };
    const sent = [];
    const io = operations(async (command, options) => {
      sent.push([command.input, options]);
      return output;
    });
    const signal = new AbortController().signal;
    assert.deepEqual(
      await io.read(location, signal),
      new Uint8Array([1, 2, 3]),
    );
    assert.deepEqual(sent[0], [
      { Bucket: 'warehouse', Key: 'events/data.parquet' },
      { abortSignal: signal },
    ]);
    output = {};
    await assert.rejects(io.read(location), {
      icebergCode: 'INVALID_RESPONSE',
    });

    await assert.rejects(io.readRange(location, -1n, 1), {
      icebergCode: 'INVALID_ARGUMENT',
    });
    await assert.rejects(
      io.readRange(location, 0n, Number.MAX_SAFE_INTEGER + 1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    const callsBeforeEmpty = sent.length;
    assert.deepEqual(await io.readRange(location, 0n, 0), new Uint8Array());
    assert.equal(sent.length, callsBeforeEmpty);

    output = {
      $metadata: { httpStatusCode: 206 },
      ContentLength: 2,
      ContentRange: 'bytes 1-2/4',
      Body: body([2, 3]),
    };
    assert.deepEqual(
      await io.readRange(location, 1n, 2, 4n),
      new Uint8Array([2, 3]),
    );
    assert.deepEqual(sent.at(-1)[0], {
      Bucket: 'warehouse',
      Key: 'events/data.parquet',
      Range: 'bytes=1-2',
    });

    let cancelled = false;
    for (const invalid of [
      { $metadata: { httpStatusCode: 200 }, ContentRange: 'bytes 1-2/4' },
      { $metadata: { httpStatusCode: 206 }, ContentRange: 'invalid' },
      {
        $metadata: { httpStatusCode: 206 },
        ContentRange: 'bytes 1-2/4',
        ContentLength: 1,
      },
    ]) {
      output = {
        ...invalid,
        Body: body([2, 3], async () => { cancelled = true; }),
      };
      await assert.rejects(io.readRange(location, 1n, 2, 4n), {
        icebergCode: 'INVALID_RESPONSE',
      });
    }
    assert.equal(cancelled, true);

    output = {
      $metadata: { httpStatusCode: 206 },
      ContentLength: 2,
      ContentRange: 'bytes 1-2/5',
      Body: body([2, 3]),
    };
    await assert.rejects(io.readRange(location, 1n, 2, 4n), {
      icebergCode: 'CORRUPT_DATA',
    });
    output = {
      $metadata: { httpStatusCode: 206 },
      ContentLength: 2,
      ContentRange: 'bytes 1-2/4',
      Body: body([2]),
    };
    await assert.rejects(io.readRange(location, 1n, 2), {
      icebergCode: 'INVALID_RESPONSE',
    });
    output = {
      $metadata: { httpStatusCode: 206 },
      ContentLength: 2,
      ContentRange: 'bytes 1-2/4',
    };
    await assert.rejects(io.readRange(location, 1n, 2), {
      icebergCode: 'INVALID_RESPONSE',
    });
  },
);

test('validates S3 object sizes and file version metadata', async () => {
  let response;
  let rejectResponse = false;
  const io = operations(async () => {
    if (rejectResponse || response instanceof Error || response === null) {
      throw response;
    }
    return response;
  });
  response = { ContentLength: 0 };
  assert.equal(await io.size(location), 0n);
  for (const invalidLength of [undefined, -1, Number.NaN, Infinity]) {
    response = { ContentLength: invalidLength };
    await assert.rejects(io.size(location), {
      icebergCode: 'INVALID_RESPONSE',
    });
  }

  for (const missing of [
    { $metadata: { httpStatusCode: 404 } },
    { $response: { statusCode: 404 } },
    { name: 'NoSuchKey' },
    { name: 'NotFound' },
  ]) {
    response = new Error('missing');
    Object.assign(response, missing);
    assert.equal(await io.getFileVersion(location), undefined);
  }
  const failure = new Error('permission denied');
  response = failure;
  await assert.rejects(
    io.getFileVersion(location),
    (error) => error === failure,
  );
  const anonymousFailure = { $metadata: {} };
  response = anonymousFailure;
  rejectResponse = true;
  await assert.rejects(
    io.getFileVersion(location),
    (error) => error === anonymousFailure,
  );
  rejectResponse = false;
  response = null;
  await assert.rejects(io.getFileVersion(location), (error) => error === null);

  for (const invalid of [
    { ETag: 'unquoted', LastModified: new Date(0) },
    { ETag: '"valid"' },
    { ETag: '"valid"', LastModified: new Date(Number.NaN) },
  ]) {
    response = invalid;
    await assert.rejects(io.getFileVersion(location), {
      icebergCode: 'INVALID_RESPONSE',
    });
  }
  response = { ETag: '"valid"', LastModified: new Date(1234) };
  assert.deepEqual(await io.getFileVersion(location), {
    version: '"valid"',
    lastModifiedMs: 1234,
  });
});

test('reads bounded S3 bodies as a byte stream and cancels oversized objects',
  async () => {
    let output = {
      ContentLength: 3,
      Body: streamBody([Uint8Array.of(1, 2), Uint8Array.of(3)]),
    };
    const io = operations(async () => output);
    assert.deepEqual(
      await io.readBounded(location, 3),
      Uint8Array.of(1, 2, 3),
    );

    let cancelled = false;
    output = {
      ContentLength: 4,
      Body: streamBody([], {
        close: false,
        onCancel() { cancelled = true; },
      }),
    };
    await assert.rejects(io.readBounded(location, 3), {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    assert.equal(cancelled, true);

    cancelled = false;
    output = {
      Body: streamBody([
        Uint8Array.of(1, 2),
        Uint8Array.of(3, 4),
      ], {
        close: false,
        onCancel() { cancelled = true; },
      }),
    };
    await assert.rejects(io.readBounded(location, 3), {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    assert.equal(cancelled, true);

    output = { Body: streamBody(['not bytes'], { close: false }) };
    await assert.rejects(io.readBounded(location, 3), {
      icebergCode: 'INVALID_RESPONSE',
    });
    for (const maximumBytes of [-1, Number.NaN, 1.5]) {
      await assert.rejects(io.readBounded(location, maximumBytes), {
        icebergCode: 'INVALID_ARGUMENT',
      });
    }
  },
);
