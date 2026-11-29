import { IcebergError } from '../../errors.js';

interface AzureXmlVisitor {
  open(path: readonly string[], attributes: ReadonlyMap<string, string>): void;
  text(path: readonly string[], value: string): void;
  close(path: readonly string[]): void;
}

type ResponseKind = 'Azure Blob listing' | 'Azure block list';

const emptyAttributes: ReadonlyMap<string, string> = new Map();
const entities = new Map([
  ['amp', '&'],
  ['lt', '<'],
  ['gt', '>'],
  ['apos', "'"],
  ['quot', '"'],
]);

const nameStart = [
  ':A-Z_a-z',
  '\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u02ff\u0370-\u037d\u037f-\u1fff',
  '\u200c-\u200d\u2070-\u218f\u2c00-\u2fef\u3001-\ud7ff',
  '\uf900-\ufdcf\ufdf0-\ufffd\u{10000}-\u{effff}',
].join('');
const nameExtra = '.0-9\u00b7\u0300-\u036f\u203f-\u2040-';
const xmlName = new RegExp(
  '[' + nameStart + '][' + nameStart + nameExtra + ']*',
  'uy',
);
const invalidXmlChar =
  /[^\t\n\r -\uD7FF\uE000-\uFFFD\u{10000}-\u{10FFFF}]/u;
const reference = /&(?:([a-z]+|#(?:[0-9]+|x[0-9a-fA-F]+));)?/g;
const whitespace = '[ \\t\\n]';
const equals = whitespace + '*=' + whitespace + '*';
const declaration = new RegExp(
  '^' + whitespace + '+version' + equals + '(?:"1\\.0"|\\x271\\.0\\x27)' +
  '(?:' + whitespace + '+encoding' + equals +
  '(["\\x27])[A-Za-z][A-Za-z0-9._-]*\\1)?' +
  '(?:' + whitespace + '+standalone' + equals + '(["\\x27])(?:yes|no)\\2)?' +
  whitespace + '*$',
);

function isSpace(char: string | undefined): boolean {
  return char === ' ' || char === '\t' || char === '\n';
}

function characterReference(ref: string): string | undefined {
  const hex = ref.startsWith('#x');
  const code = Number.parseInt(ref.slice(hex ? 2 : 1), hex ? 16 : 10);
  if (!Number.isInteger(code) || code > 0x10ffff) {
    return;
  }
  const value = String.fromCodePoint(code);
  return invalidXmlChar.test(value) ? undefined : value;
}

class AzureXmlReader {
  private offset = 0;
  private seenRoot = false;
  private readonly path: string[] = [];

  constructor(
    private readonly source: string,
    private readonly kind: ResponseKind,
    private readonly visitor: AzureXmlVisitor,
  ) {}

  read(): void {
    if (invalidXmlChar.test(this.source)) {
      this.fail('invalid XML character');
    }
    while (this.offset < this.source.length) {
      if (this.source[this.offset] === '<') {
        this.markup();
      } else {
        this.characterData();
      }
    }
    if (!this.seenRoot || this.path.length) {
      this.fail('incomplete document');
    }
  }

  private markup(): void {
    const start = this.offset;
    if (this.take('<!--')) {
      const comment = this.until('-->');
      if (comment.includes('--') || comment.endsWith('-')) {
        this.fail('invalid comment');
      }
    } else if (this.take('<![CDATA[')) {
      if (!this.path.length) {
        this.fail('CDATA outside the document element');
      }
      this.visitor.text(this.path, this.until(']]>'));
    } else if (this.take('<?')) {
      this.instruction(start);
    } else if (this.take('</')) {
      this.endTag();
    } else if (this.take('<!DOCTYPE')) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Unexpected DOCTYPE in the ' + this.kind,
      );
    } else if (this.take('<!')) {
      this.fail('unexpected XML declaration');
    } else {
      this.offset++;
      this.startTag();
    }
  }

  private instruction(start: number): void {
    const name = this.name();
    const data = this.until('?>');
    if (name.toLowerCase() === 'xml') {
      if (start !== 0 || name !== 'xml' || !declaration.test(data)) {
        this.fail('invalid XML declaration');
      }
    } else if (data && !isSpace(data[0])) {
      this.fail('invalid processing instruction');
    }
  }

  private characterData(): void {
    const next = this.source.indexOf('<', this.offset);
    const end = next < 0 ? this.source.length : next;
    const data = this.source.slice(this.offset, end);
    this.offset = end;
    if (!this.path.length) {
      if (/[^\t\n ]/.test(data)) {
        this.fail('text outside the document element');
      }
      return;
    }
    if (data.includes(']]>')) {
      this.fail('unexpected CDATA terminator');
    }
    this.visitor.text(this.path, this.decode(data));
  }

  private startTag(): void {
    if (!this.path.length) {
      if (this.seenRoot) {
        this.fail('multiple document elements');
      }
      this.seenRoot = true;
    }
    const name = this.name();
    const attributes = this.attributes();
    const empty = this.take('/>');
    if (!empty && !this.take('>')) {
      this.fail('unterminated start tag');
    }
    this.path.push(name);
    this.visitor.open(this.path, attributes);
    if (empty) {
      this.closeElement();
    }
  }

  private endTag(): void {
    const name = this.name();
    this.skipSpace();
    if (!this.take('>') || name !== this.path.at(-1)) {
      this.fail('mismatched closing tag');
    }
    this.closeElement();
  }

  private closeElement(): void {
    this.visitor.close(this.path);
    this.path.pop();
  }

  private attributes(): ReadonlyMap<string, string> {
    let attributes: Map<string, string> | undefined;
    while (true) {
      const start = this.offset;
      this.skipSpace();
      if (
        this.source[this.offset] === '>' ||
        this.source.startsWith('/>', this.offset)
      ) {
        return attributes ?? emptyAttributes;
      }
      if (start === this.offset) {
        this.fail('expected an attribute or tag terminator');
      }
      const name = this.name();
      attributes ??= new Map();
      if (attributes.has(name)) {
        this.fail('duplicate attribute');
      }
      attributes.set(name, this.attributeValue());
    }
  }

  private attributeValue(): string {
    this.skipSpace();
    if (!this.take('=')) {
      this.fail('expected an attribute value');
    }
    this.skipSpace();
    const quote = this.source[this.offset];
    if (quote !== '"' && quote !== "'") {
      this.fail('expected a quoted attribute value');
    }
    this.offset++;
    const value = this.until(quote);
    if (value.includes('<')) {
      this.fail('unexpected markup in an attribute');
    }
    return this.decode(value.replace(/[\t\n]/g, ' '));
  }

  private decode(value: string): string {
    return value.replace(reference, (_match, ref: string | undefined) => {
      if (ref === undefined) {
        this.fail('invalid entity reference');
      }
      const decoded = ref.startsWith('#')
        ? characterReference(ref)
        : entities.get(ref);
      if (decoded === undefined) {
        this.fail('invalid entity reference');
      }
      return decoded;
    });
  }

  private name(): string {
    xmlName.lastIndex = this.offset;
    const match = xmlName.exec(this.source);
    if (!match) {
      this.fail('expected an XML name');
    }
    this.offset = xmlName.lastIndex;
    return match[0];
  }

  private skipSpace(): void {
    while (isSpace(this.source[this.offset])) {
      this.offset++;
    }
  }

  private take(token: string): boolean {
    if (!this.source.startsWith(token, this.offset)) {
      return false;
    }
    this.offset += token.length;
    return true;
  }

  private until(token: string): string {
    const end = this.source.indexOf(token, this.offset);
    if (end < 0) {
      this.fail('unterminated XML construct');
    }
    const value = this.source.slice(this.offset, end);
    this.offset = end + token.length;
    return value;
  }

  private fail(reason: string): never {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Invalid ' + this.kind + ' XML: ' + reason + ' at ' + this.offset,
    );
  }
}

// Azure sends UTF-8 XML 1.0. Input bytes have already been decoded as text.
export function readAzureXml(
  source: string,
  kind: ResponseKind,
  visitor: AzureXmlVisitor,
): void {
  const xml = source.replace(/^\ufeff/, '').replace(/\r\n?/g, '\n');
  new AzureXmlReader(xml, kind, visitor).read();
}
