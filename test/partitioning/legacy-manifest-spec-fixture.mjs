import { readFile, writeFile } from 'node:fs/promises';
import { decodeInternalAvro, encodeAvro } from '../../dist/avro/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { loadSnapshotManifests } from
  '../../dist/manifests/snapshot-manifests.js';

export function legacyManifest(bytes, spec, omitId = () => true) {
  const { metadata, records, schema } = decodeInternalAvro(bytes);
  return encodeAvro(schema, records, {
    schema: metadata.schema.toString('utf8'),
    'partition-spec': stringifyIcebergJson(spec.fields.map((field, index) => {
      if (!omitId(index)) {
        return field;
      }
      const { 'field-id': _fieldId, ...legacy } = field;
      return legacy;
    })),
  });
}

export async function useLegacyInlineSnapshot(table, spec) {
  const metadata = structuredClone(table.metadata);
  const snapshot = metadata.snapshots.at(-1);
  const manifests = await loadSnapshotManifests(localFileIO, snapshot);
  snapshot.manifests = await Promise.all(manifests.map(async (manifest, i) => {
    if (manifest.partitionSpecId !== spec['spec-id']) {
      return manifest.path;
    }
    const path = new URL(`inline-${i}.avro`, table.metadataLocation);
    await writeFile(
      path, legacyManifest(await readFile(new URL(manifest.path)), spec),
    );
    return path.href;
  }));
  delete snapshot['manifest-list'];
  await writeFile(new URL(table.metadataLocation), stringifyIcebergJson(metadata));
  return LocalTable.open(table.directory);
}
