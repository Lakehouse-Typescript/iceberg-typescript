import {
  bindTable, defineSchema, optional, required, type IcebergTable, type MapValue,
} from 'iceberg-typescript';

const schema = defineSchema([
  required('id', 'long'),
  required('title', 'string'),
  optional('note', 'string'),
  required('status', 'boolean'),
  required('details', {
    type: 'struct', fields: [
      required('name', 'string'), required('rank', 'int'),
    ],
  }),
  required('items', {
    type: 'list', elementRequired: true, element: {
      type: 'struct', fields: [
        required('name', 'string'), required('rank', 'int'),
      ],
    },
  }),
  required('labels', {
    type: 'map', key: 'string', valueRequired: true, value: {
      type: 'struct', fields: [
        required('name', 'string'), required('rank', 'int'),
      ],
    },
  }),
]);

declare const table: IcebergTable;
const bound = bindTable(table, schema);
type Options = NonNullable<Parameters<typeof bound.scan>[0]>;

export async function selectedAtRuntime(
  columns: readonly ('id' | 'title')[],
  one: 'id' | 'title',
  choices: readonly ['id'] | readonly ['title'],
  rest: readonly ('status' | 'title')[],
  options: Options,
) {
  for await (const row of bound.scan().select(columns)) {
    const id: bigint | undefined = row.id;
    const title: string | undefined = row.title;
    // @ts-expect-error The list may be empty.
    const all: bigint = row.id;
    // @ts-expect-error Status is outside the selection.
    void row.status;
    void [id, title, all];
  }
  for await (const row of bound.scan({ columns: ['status', one] })) {
    const status: boolean = row.status;
    const maybe: bigint | undefined = row.id;
    // @ts-expect-error Only one of the two names will be selected.
    const title: string = row.title;
    void [status, maybe, title];
  }
  for await (const row of bound.scan().select(choices)) {
    const title: string | undefined = row.title;
    // @ts-expect-error A conditional tuple can select title instead of id.
    const id: bigint = row.id;
    void [title, id];
  }
  for await (const rows of bound.scan({ columns: ['id', ...rest] })
    .rowBatches()) {
    for (const row of rows) {
      const id: bigint = row.id;
      // @ts-expect-error The remaining names come from a variable-length list.
      const status: boolean = row.status;
      void [id, status];
    }
  }
  for await (const row of bound.scan(options)) {
    const id: bigint | undefined = row.id;
    const position: bigint | undefined = row._pos;
    // @ts-expect-error Widened options may choose an empty projection.
    const title: string = row.title;
    // @ts-expect-error The bound schema still supplies the available names.
    void row.extra;
    void [id, position, title];
  }
}

export async function nestedSelection(
  child: 'details.name' | 'details.rank',
  names: readonly 'items.element.name'[],
  attributes: readonly ('labels.value.name' | 'labels.value.rank')[],
) {
  for await (const row of bound.scan().select([child])) {
    const details: { name?: string; rank?: number } = row.details;
    // @ts-expect-error The selected child can be rank.
    const name: string = row.details.name;
    void [details, name];
  }
  for await (const row of bound.scan().select(names)) {
    const items: { name: string }[] | undefined = row.items;
    // @ts-expect-error Only name can be selected.
    void row.items?.[0]?.rank;
    void items;
  }
  for await (const row of bound.scan({ columns: attributes })) {
    const labels: MapValue<string, { name?: string; rank?: number }> |
      undefined = row.labels;
    // @ts-expect-error The list need not select both fields.
    const all: MapValue<string, { name: string; rank: number }> |
      undefined = row.labels;
    void [labels, all];
  }
}

export async function conditionalOptions(
  patch: { columns: readonly ['title'] } | { limit: number },
  optional: { columns?: readonly ['title'] },
) {
  for await (const row of bound.scan().select(['id']).withOptions(patch)) {
    const id: bigint | undefined = row.id;
    const title: string | undefined = row.title;
    // @ts-expect-error The patch can replace the prior selection.
    const original: bigint = row.id;
    // @ts-expect-error Neither branch includes status.
    void row.status;
    void [id, title, original];
  }
  for await (const row of bound.scan().select(['id']).withOptions(optional)) {
    const id: bigint | undefined = row.id;
    const title: string | undefined = row.title;
    // @ts-expect-error The patch can keep the prior selection.
    const required: string = row.title;
    // @ts-expect-error Neither branch includes status.
    void row.status;
    void [id, title, required];
  }
}

export async function columnBatches(
  one: 'id' | 'title', path: 'details' | 'details.name',
) {
  for await (const batch of bound.scan().select(['status', one]).columns()) {
    const status: readonly boolean[] = batch.columns.status;
    const ids: readonly bigint[] | undefined = batch.columns.id;
    // @ts-expect-error The selected vector can be title.
    const all: readonly bigint[] = batch.columns.id;
    // @ts-expect-error The projection omits labels.
    void batch.columns.labels;
    void [status, ids, all];
  }
  for await (const batch of bound.scan({ columns: [path] }).columns()) {
    const names: readonly { name: string }[] = batch.columns.details;
    // @ts-expect-error The nested selection may only contain name.
    const full: readonly { rank: number }[] = batch.columns.details;
    void [names, full];
  }
}

export async function selectedNullable(
  choice: readonly ['details.name'] | readonly ['details.rank'],
  maybe: readonly 'note'[],
) {
  for await (const row of bound.scan({ columns: choice })) {
    const name: string | undefined = row.details.name;
    // @ts-expect-error Both tuple branches select a different child.
    const rank: number = row.details.rank;
    void [name, rank];
  }
  for await (const row of bound.scan().select(['note'])) {
    const note: string | null = row.note;
    // @ts-expect-error A selected nullable value can be null.
    const text: string = row.note;
    void [note, text];
  }
  for await (const batch of bound.scan().select(['note']).columns()) {
    const notes: readonly (string | null)[] = batch.columns.note;
    void notes;
  }
  for await (const row of bound.scan({ columns: maybe })) {
    const maybeNote: string | null | undefined = row.note;
    // @ts-expect-error The list might be empty.
    const note: string | null = row.note;
    void [note, maybeNote];
  }
}

export async function fixedSuffix(extra: readonly ('title' | 'note')[]) {
  const selection = bound.scan().select(['status', ...extra, 'id',
    'details.name']);
  for await (const row of selection) {
    const status: boolean = row.status;
    const id: bigint = row.id;
    const name: string = row.details.name;
    // @ts-expect-error The dynamic middle can omit title.
    const title: string = row.title;
    // @ts-expect-error The fixed path selects only name.
    void row.details.rank;
    void [status, id, name, title];
  }
  for await (const batch of bound.scan({ columns: [...extra, 'id'] })
    .columns()) {
    const ids: readonly bigint[] = batch.columns.id;
    void ids;
  }
}
