function mapping(fields) {
  return fields.map((field) => ({
    'field-id': field.id,
    names: [field.name],
    ...(field.type.fields ? { fields: mapping(field.type.fields) } : {}),
  }));
}

function equal(a, b) {
  if (Object.is(a, b)) {
    return true;
  }
  if (
    a == null || b == null || typeof a !== 'object' || typeof b !== 'object'
  ) {
    return false;
  }
  const array = Array.isArray(a);
  const view = ArrayBuffer.isView(a);
  if (array !== Array.isArray(b) || view !== ArrayBuffer.isView(b)) {
    return false;
  }
  if (array || view) {
    return (
      a.length === b.length &&
      a.every((entry, index) => equal(entry, b[index]))
    );
  }
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length &&
    keys.every((key) => Object.hasOwn(b, key) && equal(a[key], b[key]));
}

function compareRows(a, b, workload, expected) {
  if (a.length !== expected || b.length !== expected) {
    throw new Error(
      `${workload}: expected ${expected} rows, got ${a.length} / ${b.length}`,
    );
  }
  for (let index = 0; index < a.length; ++index) {
    if (!equal(a[index], b[index])) {
      const show = (value) => JSON.stringify(value, (_, item) =>
        typeof item === 'bigint' ? item.toString() + 'n' : item);
      throw new Error(
        `${workload} row ${index}: ${show(a[index])} / ${show(b[index])}`,
      );
    }
  }
}

function median(samples) {
  return samples.toSorted((a, b) => a - b)[samples.length >>> 1];
}

function summarize(trials, rangeRead) {
  const samples = trials.map(({ elapsed }) => elapsed);
  const medianMs = median(samples);
  if (!Number.isFinite(medianMs) || medianMs <= 0) {
    throw new Error('Median time is below timer resolution or invalid');
  }
  return {
    medianMs,
    samples,
    ...(rangeRead && {
      requests: median(trials.map(({ requests }) => requests)),
      bytes: median(trials.map(({ bytes }) => bytes)),
    }),
  };
}

function createRange(url, size) {
  let bytes = 0;
  let requests = 0;
  return {
    async slice(start = 0, end = size, signal) {
      end = Math.min(end, size);
      requests++;
      const response = await fetch(url, {
        headers: { range: `bytes=${start}-${end - 1}` },
        signal,
      });
      const result = await response.arrayBuffer();
      if (response.status !== 206 || result.byteLength !== end - start) {
        throw new Error('Range read returned the wrong response');
      }
      bytes += result.byteLength;
      return result;
    },
    metrics: () => ({ bytes, requests }),
  };
}

export function createBench(ours, peer, compressors, Buffer) {
  return async function measure(url, workload, fixture, samples, warmups) {
    const response = await fetch(url, {
      method: workload.rangeRead ? 'HEAD' : 'GET',
    });
    if (!response.ok) {throw new Error('Missing Parquet fixture ' + url);}
    const size = Number(response.headers.get('content-length'));
    const bytes = workload.rangeRead ? undefined : await response.arrayBuffer();
    const array = bytes && new Uint8Array(bytes);
    const columns = workload.columns ??
      fixture.schema.map(({ name }) => name);
    const fieldsByName = new Map(fixture.schema.map((f) => [f.name, f]));
    const fields = columns.map((column) => fieldsByName.get(column));
    const schema = { type: 'struct', 'schema-id': 0, fields };
    const options = { nameMapping: mapping(fields) };
    const limit = workload.rows ?? fixture.rowCount;
    const codec = fixture.codec === 'snappy' || fixture.codec === 'none'
      ? undefined : compressors;
    const rangeFile = () => {
      const range = createRange(url, size);
      const file = { size, async read(start, length, signal) {
        return Buffer.from(await range.slice(start, start + length, signal));
      } };
      return { file, range };
    };
    const readOurs = async () => {
      if (array) {
        return { rows: await ours.decodeParquet(array, schema, options) };
      }
      const { file, range } = rangeFile();
      const rows = await ours.decodeParquetFileRows(file, schema, {
        ...options,
        limit,
      });
      return { rows, ...range.metrics() };
    };
    const readStream = async () => {
      const { file, range } = rangeFile();
      const rows = [];
      const iterator = ours.decodeParquetFile(file, schema, {
        ...options,
        limit,
      });
      for await (const row of iterator) {
        rows.push(row);
        if (rows.length === limit) {break;}
      }
      return { rows, ...range.metrics() };
    };
    const readPeer = async () => {
      const range = bytes ? undefined : createRange(url, size);
      const rows = await peer.parquetReadObjects({
        file: bytes ?? { byteLength: size, slice: range.slice },
        columns: workload.columns ?? (workload.fixture === 'taxi'
          ? columns : undefined),
        rowEnd: workload.rows ?? undefined,
        compressors: codec,
        utf8: false,
      });
      return { rows, ...range?.metrics() };
    };
    {
      const a = await readOurs();
      const b = await readPeer();
      compareRows(a.rows, b.rows, workload.id, limit);
      if (workload.rangeRead) {
        const stream = await readStream();
        compareRows(stream.rows, b.rows, workload.id + ' stream', limit);
      }
    }
    const reads = [readOurs, readPeer];
    if (workload.rangeRead) {reads.push(readStream);}
    const stats = reads.map(() => []);
    for (let trial = -warmups; trial < samples; trial++) {
      for (let i = 0; i < reads.length; i++) {
        const side = (Math.abs(trial) + i) % reads.length;
        globalThis.gc?.();
        const start = performance.now();
        const { rows, ...transferred } = await reads[side]();
        const elapsed = performance.now() - start;
        if (rows.length !== limit) {throw new Error('Row count changed');}
        if (trial >= 0) {stats[side].push({ elapsed, ...transferred });}
      }
    }
    const result = {
      id: workload.id,
      rows: limit,
      ours: summarize(stats[0], workload.rangeRead),
      hyparquet: summarize(stats[1], workload.rangeRead),
    };
    if (workload.rangeRead) {
      result.streaming = summarize(stats[2], true);
    }
    return result;
  };
}
