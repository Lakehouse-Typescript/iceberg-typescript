import assert from 'node:assert/strict';
import { test } from 'node:test';
import { matchesAzureBlockList } from '../../dist/io/azure/block-upload.js';
import { parseAzureFileList } from '../../dist/io/azure/list-files.js';

function listing(contents) {
  return '<EnumerationResults><Blobs>' + contents +
    '</Blobs></EnumerationResults>';
}

test('Azure listings preserve encoded names, references and markers', () => {
  const xml = '\ufeff<?xml version="1.0" ' +
    'encoding="UTF-8" standalone="yes"?>' +
    '<EnumerationResults ServiceEndpoint="https://account.example/">' +
    '<Blobs><Blob>' +
    '<Name Encoded="tr&#117;e">a%2F%EF%BF%BE%20&amp;%26</Name>' +
    '<Properties><Last-Modified>Wed, 26 Nov 2025 00:00:00 GMT</Last-Modified>' +
    '<Etag>&quot;0x1234&quot;</Etag><ResourceType>file</ResourceType>' +
    '</Properties><Metadata><名前 xml:lang="ja">ignored</名前></Metadata>' +
    '</Blob><Blob><Name>x<!-- split --><![CDATA[<&]]>&#x1F4E6;</Name>' +
    '</Blob></Blobs><?marker ignored?><NextMarker>' +
    'a\r\nb&amp;lt;&#xD;</NextMarker></EnumerationResults>';
  assert.deepEqual(parseAzureFileList(xml), {
    blobs: [
      {
        name: 'a/\ufffe &&',
        modified: 'Wed, 26 Nov 2025 00:00:00 GMT',
        etag: '"0x1234"',
        resourceType: 'file',
        encoded: true,
      },
      {
        name: 'x<&📦',
        modified: '',
        etag: '',
        resourceType: '',
        encoded: false,
      },
    ],
    marker: 'a\nb&lt;\r',
  });
  assert.deepEqual(parseAzureFileList(
    '<?xml version=\'1.0\' standalone=\'no\'?>' +
    '<EnumerationResults><Blobs/><NextMarker /></EnumerationResults>',
  ), { blobs: [], marker: '' });
});

test('Azure block confirmation uses ordered committed IDs only', () => {
  const xml = '<?xml version="1.0" encoding="utf-8"?>' +
    '<BlockList><CommittedBlocks>' +
    '<Block><Name> Q&#43;<!-- split --><![CDATA[/=]]> </Name>' +
    '<Size>4</Size></Block><Block><Name>V2==</Name></Block>' +
    '</CommittedBlocks><UncommittedBlocks><Block><Name>ignored</Name>' +
    '</Block></UncommittedBlocks></BlockList>';
  assert.equal(matchesAzureBlockList(xml, ['Q+/=', 'V2==']), true);
  assert.equal(matchesAzureBlockList(xml, ['V2==', 'Q+/=']), false);
  assert.equal(matchesAzureBlockList(xml, ['Q+/=']), false);
  assert.equal(matchesAzureBlockList(
    '<BlockList><CommittedBlocks /></BlockList>',
    [],
  ), true);
  assert.equal(matchesAzureBlockList('<BlockList/>', []), false);
  assert.equal(matchesAzureBlockList(
    '<BlockList><CommittedBlocks><Block/><Block><Name>abc</Name></Block>' +
    '</CommittedBlocks></BlockList>',
    ['abc'],
  ), false);
  assert.equal(matchesAzureBlockList(
    '<BlockList><CommittedBlocks><Block><Name>abc</Name><Name>abc</Name>' +
    '</Block></CommittedBlocks></BlockList>',
    ['abc'],
  ), false);
});

test('Azure XML rejects malformed documents and unsupported entities', () => {
  const invalid = { icebergCode: 'INVALID_RESPONSE' };
  for (const xml of [
    listing('<Blob><Name>&unknown;</Name></Blob>'),
    listing('<Blob><Name>&#xD800;</Name></Blob>'),
    listing('<Blob><Name>&#0;</Name></Blob>'),
    listing('<Blob><Name>&amp</Name></Blob>'),
    listing('<Blob><Name>a\u0001b</Name></Blob>'),
    listing('<Blob><Name>bad]]>data</Name></Blob>'),
    listing('<Blob><Name Encoded="true" Encoded="false">a</Name></Blob>'),
    listing('<Blob><Name Encoded="a<b">a</Name></Blob>'),
    listing('<Blob><Name><![CDATA[unfinished</Name></Blob>'),
    listing('<Blob><Name>x</Blob>'),
    listing('<!-- invalid -- comment -->'),
    listing('') + '<Extra/>',
    listing('') + 'nonwhitespace',
    '<!DOCTYPE EnumerationResults [<!ENTITY marker "test">]>' + listing(''),
  ]) {
    assert.throws(() => parseAzureFileList(xml), invalid, xml);
  }

  for (const xml of [
    '<BlockList><CommittedBlocks></BlockList>',
    '<!DOCTYPE BlockList><BlockList><CommittedBlocks/></BlockList>',
  ]) {
    assert.throws(() => matchesAzureBlockList(xml, []), invalid);
  }
});
