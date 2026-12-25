import { RecordBatch, scanArrow, scanArrowIPC, readIPCStream }
  from './iceberg-arrow.mjs';
import { RestCatalog as BundleCatalog } from './iceberg.mjs';
import { RestCatalog as RestEntrypoint } from './rest.js';
import { RestCatalog } from './root.js';

if (RestCatalog !== RestEntrypoint || RestCatalog !== BundleCatalog) {
  throw new Error('The web entry points must share the REST catalog class');
}
if (Object.hasOwn(RestCatalog, 'connectGlue') ||
    Object.hasOwn(RestCatalog, 'connectBasin')) {
  throw new Error('Platform connectors belong to their own entry points');
}

async function rejects(action, message) {
  try {
    await action();
  } catch (error) {
    if (message.test(error.message)) {
      return;
    }
    throw error;
  }
  throw new Error('Expected failure: ' + message);
}

async function exerciseRewrites(catalog, id, first) {
  const where = (value) => ({ op: 'eq', column: 'id', value });
  const appended = first + 3n;
  await catalog.append(id, [
    { id: appended, name: 'before merge' },
    { id: appended + 1n, name: 'delete me' },
  ]);
  await catalog.updateWhere(id, where(first), { name: 'updated' });
  await catalog.mergeInto(id, [{ id: appended, name: 'merged' }], {
    keys: ['id'],
  });
  await catalog.deleteWhere(id, where(appended + 1n));
  await catalog.compact(id, { selection: { rewriteAll: true } });
  const table = await catalog.openTable(id);
  const files = await table.planFiles();
  const rows = await Array.fromAsync(table.scan());
  return {
    files: files.length,
    rows: rows.map(({ id, name }) => [String(id), name]).sort(),
  };
}

export async function exerciseTable(catalogUrl, io, fetch) {
  const probe = 's3://iceberg/probe/literal%20key';
  await io.write(probe, Uint8Array.of(0, 1, 2, 3));
  await rejects(() => io.write(probe, Uint8Array.of(9)), /412|already exists/i);
  const bytes = await io.readRange(probe, 1n, 2);
  if (String(bytes) !== '1,2' || (await io.size(probe)) !== 4n) {
    throw new Error('Invalid range read');
  }
  await io.delete(probe);
  await rejects(() => io.read(probe), /404|does not exist/i);

  const catalog = await RestCatalog.connect(catalogUrl, {
    fetch,
    fileIO: () => io,
  });
  const id = { namespace: ['demo'], name: 'table' };
  const first = 9007199254740999n;
  for (const [index, format] of ['parquet', 'avro', 'orc'].entries()) {
    await catalog.append(
      id,
      [
        {
          id: first + BigInt(index),
          name: format === 'avro' ? null : '雪 ' + format,
        },
      ],
      { format },
    );
  }
  const freshCatalog = await RestCatalog.connect(catalogUrl, {
    fetch,
    fileIO: () => io,
  });
  const readLimits = { inFlightReadBytes: 64 * 1024 };
  const fromCatalog = await Array.fromAsync(
    freshCatalog.scan(id, {
      columns: ['id'],
      where: { op: 'eq', column: 'id', value: first + 2n },
      readLimits,
    }),
  );
  if (fromCatalog.length !== 1 || fromCatalog[0].id !== first + 2n) {
    throw new Error('Catalog scan returned the wrong rows');
  }
  const table = await catalog.openTable(id);
  const rows = await Array.fromAsync(
    table.scan({
      where: { op: 'gte', column: 'id', value: first + 1n },
      readLimits,
    }),
  );
  const batches = await Array.fromAsync(
    scanArrow(table, {
      columns: ['id', 'name'], fileConcurrency: 2, readLimits,
    }),
  );
  const ipc = await Array.fromAsync(readIPCStream(scanArrowIPC(table)));
  if (batches.some((batch) => !(batch instanceof RecordBatch)) ||
      ipc.reduce((n, b) => n + b.numRows, 0) !==
        batches.reduce((n, b) => n + b.numRows, 0)) {
    throw new Error('Arrow scans did not use the application Arrow runtime');
  }
  return {
    rows: rows.map(({ id, name }) => [String(id), name]).sort(),
    count: String(await table.countRows()),
    arrowRows: batches.reduce((sum, batch) => sum + batch.numRows, 0),
    rewrites: await exerciseRewrites(catalog, id, first),
  };
}

export async function exerciseNativeV4(
  catalogUrl, io, fetch = globalThis.fetch,
) {
  const catalog = await RestCatalog.connect(catalogUrl, {
    fetch,
    fileIO: () => io,
  });
  const id = { namespace: ['demo'], name: 'native-v4' };
  const first = await catalog.append(id, [
    { id: 1n, name: 'original' },
    { id: 2n, name: 'deleted' },
  ]);
  const snapshotId = first.metadata['current-snapshot-id'];
  let table = await catalog.openTable(id);
  const [{ file }] = await table.planFiles();
  await catalog.updateWhere(
    id, { op: 'eq', column: 'id', value: 1n }, { name: 'updated' },
    { columnFiles: true },
  );
  await catalog.deletePositions(id, [{ path: file.path, position: 1n }]);

  table = await catalog.openTable(id);
  const [task] = await table.planFiles();
  const wire = await fetch(new URL('/v1/namespaces/demo/tables/native-v4',
    catalogUrl));
  const { metadata } = await wire.json();
  const root = metadata.snapshots.at(-1)['root-manifest'];
  const rows = ({ id, name }) => [String(id), name];
  return {
    relativeRoot: root.startsWith('metadata/') && root.endsWith('.parquet'),
    sameDataFile: task.file.path === file.path,
    columnFiles: task.file.columnFiles?.length,
    colocatedVector: task.deletes[0]?.file.colocated,
    current: (await Array.fromAsync(table.scan())).map(rows),
    historical: (await Array.fromAsync(table.scan({ snapshotId }))).map(rows),
  };
}

export async function exerciseLimits(
  catalogUrl,
  io,
  fetch,
  rowsPerFormat,
  maxRowsPerFile,
) {
  const catalog = await RestCatalog.connect(catalogUrl, {
    fetch,
    fileIO: () => io,
  });
  const id = { namespace: ['demo'], name: 'table' };
  const formats = ['parquet', 'avro', 'orc'];
  const count = rowsPerFormat * formats.length;
  const min = -(1n << 63n);
  const max = (1n << 63n) - 1n;
  const base = max - BigInt(count - 1);
  const value = (index) => (index % 7 === 0 ? null : '雪🧊 e\u0301 ' + index);
  const key = (index) => (index === 0 ? min : base + BigInt(index));
  const time = {};
  let historicalSnapshot;

  for (const [formatIndex, format] of formats.entries()) {
    const startIndex = formatIndex * rowsPerFormat;
    function* rows() {
      for (
        let index = startIndex;
        index < startIndex + rowsPerFormat;
        index++
      ) {
        yield { id: key(index), name: value(index) };
      }
    }
    const start = performance.now();
    const written = await catalog.append(id, rows(), {
      format,
      maxRowsPerFile,
    });
    time[format] = Math.round(performance.now() - start);
    historicalSnapshot ??= written.metadata['current-snapshot-id'];
  }

  const table = await catalog.openTable(id);
  const files = (await table.planFiles()).length;
  const visited = new Uint8Array(count);
  const threshold = count - Math.min(rowsPerFormat, 137);
  let rows = 0;
  const selected = new Set();
  let historical = 0;
  const start = performance.now();
  await Promise.all([
    (async () => {
      for await (const batch of scanArrow(table, {
        columns: ['id', 'name'],
        batchSize: 1024,
        fileConcurrency: 8,
      })) {
        const ids = batch.getChild('id');
        const names = batch.getChild('name');
        for (let row = 0; row < batch.numRows; row++) {
          const rowId = ids.get(row);
          const index = rowId === min ? 0 : Number(rowId - base);
          if (
            index < 0 ||
            index >= count ||
            visited[index] ||
            names.get(row) !== value(index)
          ) {
            throw new Error(
              'Invalid, duplicated, or corrupted Arrow row at ' + index,
            );
          }
          visited[index] = 1;
          rows++;
        }
      }
    })(),
    (async () => {
      for await (const row of catalog.scan(id, {
        where: { op: 'gte', column: 'id', value: key(threshold) },
      })) {
        if (
          row.id < key(threshold) ||
          row.id > max ||
          selected.has(row.id) ||
          row.name !== value(Number(row.id - base))
        ) {
          throw new Error('Incorrect filtered row ' + row.id);
        }
        selected.add(row.id);
      }
    })(),
    (async () => {
      for await (const batch of table.scanColumns({
        snapshotId: historicalSnapshot,
        columns: ['id'],
        fileConcurrency: 4,
      })) {
        historical += batch.rowCount;
      }
    })(),
  ]);
  time.scan = Math.round(performance.now() - start);
  if ((await table.countRows()) !== BigInt(count)) {
    throw new Error('Metadata count disagrees with the source');
  }
  return { rows, selected: selected.size, historical, files, time };
}
