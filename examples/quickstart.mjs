import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { bindTable, LocalTable } from 'iceberg-typescript/table';

const directory = await mkdtemp(join(tmpdir(), 'iceberg-'));

try {
  const schema = defineSchema([
    required('event', 'string'),
    required('channel', 'string'),
  ]);
  const local = await LocalTable.create(directory, schema);
  let table = bindTable(local, schema);
  table = await table.append([
    { event: 'purchase', channel: 'web' },
    { event: 'page_view', channel: 'mobile' },
  ]);

  for await (const row of table.scan({ columns: ['event', 'channel'] })) {
    console.log(row.event + ' via ' + row.channel);
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
