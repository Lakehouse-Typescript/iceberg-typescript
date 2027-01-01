import { catalogError } from '../../errors.js';
import type { FileIO } from '../../../io/files/file-io.js';
import { parseMetadataObject } from '../../../metadata/index.js';
import {
  collectManifestPaths, prepareManifestAppend,
} from '../../../write/append/manifest-import.js';
import type {
  AppendFilesOptions, ManifestPaths,
} from '../../../write/append/index.js';
import { usesV4RootManifests } from '../../../metadata/partitioning/layout.js';
import { resolveMetadataPath } from '../../../metadata/location.js';
import { writeBranchSnapshot } from '../../../metadata/snapshot/index.js';
import { mainBranch } from '../../../metadata/schema/values.js';
import type { DeepReadonly, Snapshot, TableMetadata }
  from '../../../metadata/index.js';
import { migrateInheritedVectors }
  from '../../../maintenance/deletes/inherited-vectors.js';
import {
  planManifestRewrite, type RewriteManifestsOptions,
} from '../../../maintenance/manifests/rewrite.js';
import { readV4Root } from '../../../manifests/v4/read-tree.js';
import type { DeleteOptions } from '../../../write/delete/index.js';
import type { PrepareDraftWrite } from './draft-write.js';
import type { CherryPickOptions, planCherryPick } from '../../../table/cherry-pick/index.js';

export async function planDraftCherryPick(
  io: FileIO | undefined,
  metadata: TableMetadata,
  selected: bigint,
  settings: CherryPickOptions,
): ReturnType<typeof planCherryPick> {
  if (!io) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'REST transaction cherry-pick requires file I/O',
    );
  }
  const { planCherryPick: plan } = await import('../../../table/cherry-pick/index.js');
  return plan(io, metadata, selected, settings);
}

interface DraftMaintenance {
  table(): { metadata: DeepReadonly<TableMetadata> };
  io: FileIO | undefined;
  writable: boolean;
  guarded: boolean;
  convertEqualityDeletes(options: DeleteOptions): Promise<void>;
  rewritePositionDeleteFiles(options: DeleteOptions): Promise<void>;
  writeOperation(
    options: DeleteOptions,
    prepare: PrepareDraftWrite,
  ): Promise<void>;
}

export async function appendDraftManifests(
  draft: DraftMaintenance,
  data: ManifestPaths,
  options: AppendFilesOptions,
): Promise<void> {
  await draft.writeOperation(options, async (io, table, parent) => {
    const paths = await collectManifestPaths(data, options.signal);
    if (!paths.length) {
      return;
    }
    const planned = await prepareManifestAppend(
      io, table, parent, paths, options,
    );
    return {
      ...planned,
      removed: [],
      created: [],
      stageOnly: options.stageOnly === true,
    };
  });
}

export async function rewriteDraftManifests(
  draft: DraftMaintenance,
  options: RewriteManifestsOptions,
): Promise<void> {
  await draft.writeOperation(options, async (io, table, parent) => {
    const rewrite = await planManifestRewrite(io, table, parent, options);
    return (
      rewrite && {
        groups: [],
        removed: [],
        created: [],
        summary: rewrite.summary,
        rewrite,
      }
    );
  });
}

export async function finalizeRestV4Upgrade(
  draft: DraftMaintenance,
  options: DeleteOptions,
): Promise<void> {
  if (!draft.writable || !draft.io) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'REST v4 finalization requires writable file I/O',
    );
  }
  let base = cloneMetadata(draft);
  if (!usesV4RootManifests(base)) {
    throw catalogError(
      'UNSUPPORTED_FEATURE', 'Finalization requires native Iceberg v4',
    );
  }
  if (!draft.guarded) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'REST v4 finalization requires a metadata location guard',
    );
  }

  const branch = options.branch ?? mainBranch;
  let parent = writeBranchSnapshot(base, branch);
  const io = draft.io;
  const legacyPaths = async (
    metadata: TableMetadata,
    snapshot: Snapshot | undefined,
  ): Promise<Set<string>> => {
    if (!snapshot) {
      return new Set();
    }
    const { files } = await readV4Root(
      io, metadata, snapshot, options.encryption,
    );
    return new Set(files.flatMap((file) =>
      file.manifestInfo?.formatVersion === 0
        ? [resolveMetadataPath(metadata.location, file.location)]
        : [],
    ));
  };

  if (parent && parent['root-manifest'] === undefined) {
    await draft.writeOperation(options, async () => ({
      groups: [],
      removed: [],
      created: [],
      summary: { operation: 'replace' },
    }));
    base = cloneMetadata(draft);
    parent = writeBranchSnapshot(base, branch) ?? parent;
  }
  if (!(await legacyPaths(base, parent)).size) {
    return;
  }

  await draft.convertEqualityDeletes(options);
  await draft.rewritePositionDeleteFiles(options);
  await draft.writeOperation(options, (io, metadata, _, root) =>
    migrateInheritedVectors(io, metadata, root, options),
  );

  base = cloneMetadata(draft);
  parent = writeBranchSnapshot(base, branch) ?? parent;
  const paths = await legacyPaths(base, parent);
  if (paths.size) {
    await draft.writeOperation(options, async (io, metadata, snapshot) => {
      const rewrite = await planManifestRewrite(
        io, metadata, snapshot, options, paths,
      );
      return rewrite && {
        groups: [],
        removed: [],
        created: [],
        summary: rewrite.summary,
        rewrite,
      };
    });
  }
}

function cloneMetadata(draft: DraftMaintenance): TableMetadata {
  return parseMetadataObject(structuredClone(draft.table().metadata));
}
