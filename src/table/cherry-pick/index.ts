import {
  collectReplayChanges, collectV4Removals,
} from './changes.js';
import {
  assertUnchangedPartitions, retirePuffinVectors, validateLiveFiles,
} from './live-files.js';
import { cherryPickManifests } from './manifests.js';
import { selectCherryPick } from './selection.js';
import type { FileIO } from '../../io/files/file-io.js';
import type {
  ContentFileDescriptor,
  LoadedManifest,
  ManifestFile,
} from '../../manifests/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { SnapshotRefChanges } from '../snapshot-refs.js';
import { appendSummary, replacementSummary } from '../../write/index.js';
import type { AppendOptions, ContentGroup } from '../../write/index.js';

export type CherryPickOptions = Pick<
  AppendOptions,
  'branch' | 'encryption' | 'retries' | 'engineName' | 'engineVersion'
>;

interface ReplaySnapshot {
  groups: ContentGroup[];
  removed: ContentFileDescriptor[];
  prior: ManifestFile[];
  loaded: Map<string, LoadedManifest>;
  summary: Record<string, string>;
}

type CherryPickPlan =
  { fastForward: SnapshotRefChanges } | { replay: ReplaySnapshot };

export async function planCherryPick(
  io: FileIO,
  table: TableMetadata,
  snapshotId: bigint,
  options: CherryPickOptions,
): Promise<CherryPickPlan> {
  const selection = selectCherryPick(table, snapshotId, options.branch);
  if ('fastForward' in selection) {
    return selection;
  }
  const { source, head, base, intervening, overwrite, wapId } = selection;
  const manifests = cherryPickManifests(io, table, options);
  const sourceManifests = await manifests.list(source);
  const changes = await collectReplayChanges(
    manifests, source, sourceManifests, overwrite,
  );

  if (overwrite) {
    if (base && source['root-manifest'] !== undefined) {
      await collectV4Removals(manifests, sourceManifests, base, changes);
    }
    await assertUnchangedPartitions(manifests, intervening, changes.partitions);
  }
  const prior = head ? await manifests.list(head) : [];
  const { loaded, removedFiles } = await validateLiveFiles(
    manifests, prior, changes,
  );
  if (table['format-version'] >= 3 && removedFiles.length) {
    await retirePuffinVectors(manifests, prior, loaded, removedFiles);
  }
  const files = Array.from(changes.added.values());
  return {
    replay: {
      groups: Array.from(changes.groups.values()),
      removed: removedFiles,
      prior,
      loaded,
      summary: {
        ...(overwrite
          ? replacementSummary(files, removedFiles)
          : appendSummary(files)),
        'source-snapshot-id': String(snapshotId),
        ...(wapId ? { 'published-wap-id': wapId } : {}),
      },
    },
  };
}
