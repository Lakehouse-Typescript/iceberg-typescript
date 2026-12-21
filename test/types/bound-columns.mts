import {
  bindTable, defineSchema, optional, required,
} from 'iceberg-typescript';
import type { Predicate } from 'iceberg-typescript';
import type { LocalTableInstance } from 'iceberg-typescript/table';

const schema = defineSchema([
  required('id', 'long'),
  optional('details', {
    type: 'struct',
    fields: [required('name', 'string'), optional('a.b', 'int')],
  }),
  required('items', {
    type: 'list',
    element: { type: 'struct', fields: [required('code', 'string')] },
  }),
  required('labels', {
    type: 'map',
    key: 'string',
    value: { type: 'struct', fields: [required('text', 'string')] },
  }),
  optional('payload', 'variant'),
  required('literal.name', 'string'),
]);

declare const table: LocalTableInstance;

export async function boundColumns() {
  const bound = bindTable(table, schema);
  const scan = bound.scan({
    columns: [
      'id', ['details', 'a.b'], 'items.element.code', 'labels.value.text',
    ],
    where: {
      op: 'and',
      predicates: [
        { op: 'eq', column: 'details.name', value: 'User03' },
        { op: 'not', predicate: { op: 'is-null', column: ['details', 'a.b'] } },
      ],
    },
    statsFields: ['items.element.code'],
  });
  await scan.limit(10).select(['literal.name', ['details', 'name']])
    .where({ op: 'gte', column: 'id', value: 1n }).planFiles();
  for await (const row of scan.select(['details.name'])) {
    const name: string | undefined = row.details?.name;
    void name;
  }
  for await (const row of bound.scan().select(['id', '_file', '_row_id'])) {
    const file: string = row._file;
    const rowId: bigint | null = row._row_id;
    void file;
    void rowId;
  }
  for await (const row of bound.scan({ columns: ['id', '_pos'] })) {
    const id: bigint = row.id;
    const position: bigint = row._pos;
    // @ts-expect-error Unselected fields are absent.
    const details = row.details;
    void [id, position, details];
  }
  bound.scan().where({ op: 'eq', column: '_row_id', value: 1n });
  bound.scan().select([['_partition', 'partition_field']]);
  bound.scan().where({
    op: 'is-null',
    child: {
      type: 'extract', source: { type: 'reference', name: 'payload' },
      path: ['name'], 'data-type': 'string',
    },
  });
  bound.scan().where({
    op: 'is-null',
    child: {
      type: 'apply', function: 'example',
      arguments: [{
        op: 'not', predicate: { op: 'is-null', column: 'details.name' },
      }],
    },
  });
  const invalidExpression = {
    op: 'is-null',
    child: {
      type: 'apply', function: 'example',
      arguments: [{ type: 'reference', name: 'missing' }],
    },
  } satisfies Predicate;
  // @ts-expect-error References inside function arguments are checked.
  bound.scan().where(invalidExpression);
  await bound.scan().where({
    op: 'eq',
    left: { type: 'reference', name: 'details.name' },
    right: { type: 'literal', value: 'User03' },
  }).limit(1).rows().next();
  const refreshed = await (await bound.append([{
    id: 1n, items: [], labels: new Map(), 'literal.name': 'x',
  }])).refresh();
  refreshed.scan().select(['id']);
  // @ts-expect-error Unknown top-level column.
  bound.scan().select(['missing']);
  // @ts-expect-error Unknown nested column.
  bound.scan().select(['details.missing']);
  // @ts-expect-error A dotted field name needs a path tuple.
  bound.scan().select(['details.a.b']);
  // @ts-expect-error Unknown tuple segment.
  bound.scan().select([['items', 'element', 'missing']]);
  // @ts-expect-error Predicates cannot traverse list elements.
  bound.scan().where({ op: 'eq', column: 'items.element.code', value: 'x' });
  // @ts-expect-error Unknown predicate column after chaining.
  bound.scan().limit(2).where({ op: 'eq', column: 'missing', value: 1 });
  // @ts-expect-error Unknown metadata column.
  bound.scan().select(['_missing']);
  bound.scan({
    // @ts-expect-error Unknown nested predicate reference.
    where: { op: 'not', predicate: { op: 'is-null', column: 'bad' } },
  });
  // @ts-expect-error Unknown expression reference.
  bound.scan().where({
    op: 'is-null', child: { type: 'reference', name: 'bad' },
  });
  // @ts-expect-error Unknown projection in initial options.
  bound.scan({ columns: ['missing'] });
  // @ts-expect-error Unknown projection in updated options.
  bound.scan().withOptions({ columns: ['missing'] });
  // @ts-expect-error Unknown statistics column.
  bound.scan({ statsFields: ['missing'] });
  // @ts-expect-error Binding stays typed after append and refresh.
  refreshed.scan().select(['missing']);
  const dynamic: string = 'id';
  // @ts-expect-error Dynamic strings require the unbound table.
  bound.scan().select([dynamic]);
  return bound.table.scan({ columns: [dynamic] });
}
