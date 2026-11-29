import { IcebergError } from '../../../errors.js';
import type { FlatColumn } from './types.js';

const scalarChecks = new Map([
  ['int', 'kind === "number" && (value | 0) === value'],
  [
    'long',
    'kind === "bigint" && value >= -0x8000000000000000n && value ' +
      '<= 0x7fffffffffffffffn',
  ],
  ['string', 'kind === "string" && wellFormed.call(value)'],
  ['boolean', 'kind === "boolean"'],
  ['double', 'kind === "number"'],
]);

export function scalarRowCode(
  columns: readonly FlatColumn[],
  names: readonly string[],
) {
  const mismatch = names
    .map((name, index) => `keys[${index}] !== ${name}`)
    .join(' || ');
  const reads = names
    .map((name, index) => {
      // Earlier getters may remove later properties.
      const checkOwn = index === 0 ? '' : `if (hasOwn(row, ${name})) `;
      const data = `data${index}`;
      const required = `required${index}`;
      const type = columns[index]?.field.type;
      const canonical =
        typeof type === 'string'
          ? (scalarChecks.get(type) ?? 'false')
          : 'false';
      const normalize = type === 'int' ? 'value = value | 0;' : '';
      return `${checkOwn}{
      let value = row[${name}];
      const kind = typeof value;
      if (${canonical}) {
        ${normalize}
        ${type === 'string' ? 'stringBytes += value.length * 2;' : ''}
      } else {
        if (value == null && !${required}) {
          value = null;
        } else if (kind === "string") {
          checked = false;
          stringBytes += value.length * 2;
        } else if (value !== null && kind === "object") {
          checked = false;
          copies ??= new Map([[row, { __proto__: null }]]);
          value = copy(value, copies);
        } else if (kind === "function" || kind === "symbol") {
          checked = false;
          value = copy(value);
        } else checked = false;
      }
      ${data}[index] = value;
    }${index === 0 ? '' : ` else { checked = false; delete ${data}[index]; }`}`;
    })
    .join('\n');
  const targets = columns
    .map(
      (_, index) => `
    const column${index} = columns[${index}];
    const data${index} = column${index}.data;
  `,
    )
    .join('\n');
  const requirements = columns
    .map(
      (_, index) => `const required${index} = column${index}.field.required;`,
    )
    .join('\n');
  const conversions = columns
    .map(({ field }, index) => {
      const column = `column${index}`;
      const value = `stored${index}`;
      const data = `data${index}`;
      const common = `normalizeValue(${column}.field, ${data}, index, ${value
        })`;
      const normalized =
        field.type === 'int'
          ? `typeof ${value} === "number" && (${value} | 0) === ${value} ? ${
            value} | 0 : ${common}`
          : common;
      return `const ${value} = ${data}[index];\n${data}[index] = ${normalized
        };`;
    })
    .join('\n');
  return { mismatch, reads, targets, requirements, conversions };
}

const rowAndKeys = `
  signal?.throwIfAborted();
  const row = rows[next];
  const plain = immediate(row);
  const keys = plain ? Object.keys(row) : undefined;
`;
const stopRun =
  `run.stopped = true; run.source = row; run.immediate = plain;`;

export function packedReaderBody(
  names: readonly string[],
  mismatch: string,
): string {
  const columnCount = names.length;
  const packedTargets = names
    .map((_, index) => `const data${index} = packed[${index}];`)
    .join('\n');
  const packedReads = (order?: readonly number[]) =>
    (order ?? names.map((_, position) => position))
      .map((column, position) => {
        const name = names[column];
        if (name === undefined) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            'Missing packed Parquet field name',
          );
        }
        return (
          '{\n        const own = ' +
          `${position === 0 ? 'true' : `hasOwn(row, ${name})`}` +
          ';\n        const value = own ? row[' +
          `${name}` +
          '] : undefined;\n        if (typeof value !== "number" || ' +
          '(value | 0) !== value) {\n          run.failed = { row, ' +
          'position: ' +
          `${position}` +
          ', own, value' +
          `${order ? `, order: [${order.join(',')}]` : ''}` +
          ' };\n          break packedRows;\n        }\n        data' +
          `${column}` +
          '[index] = value;\n      }'
        );
      })
      .join('\n');
  const reordered =
    columnCount === 2
      ? `if (keys[0] === ${names[1]} && keys[1] === ${names[0]}) { ${
        packedReads([1, 0])} }
       else { ${stopRun} break; }`
      : `if (!captureReordered(row, keys, packed, index, run)) {
        if (!run.failed) { ${stopRun} }
        break;
      }`;
  return `
    ${packedTargets}
    const packedEnd = packed[0].length;
    const limit = Math.min(maxRows, Math.ceil(maxBytes / ${columnCount * 8}));
    let next = run.next;
    let index = run.length;
    packedRows: while (next < rows.length && index < packedEnd) {
      ${rowAndKeys}
      if (!keys || keys.length !== ${columnCount}) { ${stopRun} break; }
      if (${mismatch}) { ${reordered} }
      else { ${packedReads()} }
      next++;
      index++;
      if (index >= limit) {
        run.full = true;
        break;
      }
    }
    run.next = next;
    run.length = index;
  `;
}

export function arrayReaderBody(
  columnCount: number,
  { targets, requirements, mismatch, reads }: ReturnType<typeof scalarRowCode>,
): string {
  return `
    ${targets}
    ${requirements}
    let next = run.next;
    let index = run.length;
    let complete = run.fullyChecked;
    let totalStringBytes = run.stringBytes;
    while (next < rows.length) {
      ${rowAndKeys}
      if (!keys || keys.length !== ${columnCount} || ${mismatch}) {
        ${stopRun}
        break;
      }
      let copies;
      let checked = true;
      let stringBytes = 0;
      ${reads}
      complete &&= checked;
      totalStringBytes += stringBytes;
      next++;
      index++;
      if (index >= maxRows || index * ${columnCount * 8
        } + totalStringBytes >= maxBytes) {
        run.full = true;
        break;
      }
    }
    run.next = next;
    run.length = index;
    run.stringBytes = totalStringBytes;
    run.fullyChecked = complete;
  `;
}
