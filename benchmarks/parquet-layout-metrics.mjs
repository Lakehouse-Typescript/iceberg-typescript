import { open } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';

async function readExactly(file, offset, length) {
  const bytes = Buffer.alloc(length);
  let read = 0;
  while (read < length) {
    const result = await file.read(bytes, read, length - read, offset + read);
    if (!result.bytesRead) {throw new Error('Unexpected end of Parquet file');}
    read += result.bytesRead;
  }
  return bytes;
}

export async function parquetLayoutMetrics(build, tasks, schema, where) {
  const [footer, parquet, pruning, predicates] = await Promise.all([
    import(new URL('parquet/read/file/footer.js', build)),
    import(new URL('parquet/schema.js', build)),
    import(new URL('parquet/read/projection/pruning.js', build)),
    import(new URL('predicate/index.js', build)),
  ]);
  const bound = where && predicates.bindScanPredicate(schema, where);
  const options = bound ? { parquetPruning: {
    fieldIds: bound.fieldIds,
    bloomFieldIds: new Set(bound.bloomFields?.() ?? []),
    mightMatch: (metrics) => bound.mightMatch(metrics),
    onSkip() {},
  } } : {};
  let totalRowGroups = 0;
  let statisticsSkippedRowGroups = 0;
  let rowsInCandidateGroups = 0;
  for (const { file: task } of tasks) {
    if (task.format !== 'PARQUET') {
      throw new Error('Expected a Parquet data file');
    }
    const path = task.path.startsWith('file:')
      ? fileURLToPath(task.path) : task.path;
    const file = await open(path, 'r');
    try {
      const { size } = await file.stat();
      const trailer = await readExactly(file, size - 8, 8);
      const length = footer.parquetFooterLength(trailer, size);
      const bytes = await readExactly(file, size - 8 - length, length);
      const { metadata, statistics } = footer.parseParquetScanFooter(bytes);
      const tree = parquet.parquetSchema(metadata);
      const plan = bound && pruning.planParquetPruning({
        tree, schema, options, statistics, membership: undefined,
        missingColumns: pruning.parquetMissingColumns(tree, schema, options),
        paths: new Map(), rowGroupCount: metadata.row_groups.length,
      });
      for (const [index, group] of metadata.row_groups.entries()) {
        const rows = Number(group.num_rows);
        totalRowGroups++;
        const match = await plan?.matchGroup?.(group, index, rows);
        if (match === 'none') {statisticsSkippedRowGroups++;}
        else {rowsInCandidateGroups += rows;}
      }
    } finally {await file.close();}
  }
  return { totalRowGroups, statisticsSkippedRowGroups, rowsInCandidateGroups };
}
