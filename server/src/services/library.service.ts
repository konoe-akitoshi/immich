import { BadRequestException, Injectable } from '@nestjs/common';
import { Insertable } from 'kysely';
import { R_OK } from 'node:constants';
import path, { isAbsolute, parse } from 'node:path';
import { JOBS_LIBRARY_PAGINATION_SIZE } from 'src/constants.js';
import { StorageCore } from 'src/cores/storage.core.js';
import { OnEvent, OnJob } from 'src/decorators.js';
import {
  CreateLibraryDto,
  LibraryResponseDto,
  LibraryStatsResponseDto,
  UpdateLibraryDto,
  ValidateLibraryDto,
  ValidateLibraryImportPathResponseDto,
  ValidateLibraryResponseDto,
  mapLibrary,
} from 'src/dtos/library.dto.js';
import {
  AssetStatus,
  AssetType,
  ChecksumAlgorithm,
  CronJob,
  DatabaseLock,
  ImmichWorker,
  JobName,
  JobStatus,
  LibraryChange,
  QueueName,
} from 'src/enum.js';
import type { LibraryScanAsset } from 'src/repositories/asset.repository.js';
import type { ArgOf } from 'src/repositories/event.repository.js';
import type { WalkedFiles } from 'src/repositories/storage.repository.js';
import { Resource } from 'src/resource-paths.js';
import { AssetTable } from 'src/schema/tables/asset.table.js';
import { BaseService } from 'src/services/base.service.js';
import type { ILibraryFileJob, JobOf } from 'src/types.js';
import { mimeTypes } from 'src/utils/mime-types.js';
import { batched, findOrFail, handlePromiseError } from 'src/utils/misc.js';
import { compareUtf8, requireAscending } from 'src/utils/ordered.js';

type LibraryFile = { originalPath: string; checksum: Buffer; checksumAlgorithm: ChecksumAlgorithm };

const UPLOAD_LIBRARY_JOB_SIZE = 1000;
const UPLOAD_LIBRARY_BATCH_SIZE = 50;

const NO_FILES: WalkedFiles = { files: [], modified: [] };

const changeOnDisk = (asset: LibraryScanAsset, modified: number): LibraryChange | undefined => {
  if (asset.isOffline) {
    return asset.status === AssetStatus.Deleted ? undefined : LibraryChange.Online;
  }

  return asset.fileModifiedAt.valueOf() === modified ? undefined : LibraryChange.Refresh;
};

const changeWhenMissing = (asset: LibraryScanAsset): LibraryChange | undefined =>
  asset.isOffline ? undefined : LibraryChange.Offline;

export async function* diffLibrary(
  walk: AsyncIterable<WalkedFiles>,
  scan: AsyncIterable<LibraryScanAsset[]>,
): AsyncGenerator<[LibraryChange, string[]]> {
  const disk = walk[Symbol.asyncIterator]();
  const database = scan[Symbol.asyncIterator]();
  let lastFile: string | undefined;
  let lastAsset: string | undefined;
  const nextFiles = async (): Promise<WalkedFiles> => {
    const { value = NO_FILES } = await disk.next();
    lastFile = requireAscending(value.files, lastFile, 'File walk');
    return value;
  };
  const nextAssets = async (): Promise<LibraryScanAsset[]> => {
    const { value = [] } = await database.next();
    lastAsset = requireAscending(
      value.map(({ originalPath }: LibraryScanAsset) => originalPath),
      lastAsset,
      'Library asset stream',
    );
    return value;
  };

  const pending: Record<LibraryChange, string[]> = {
    [LibraryChange.Import]: [],
    [LibraryChange.Offline]: [],
    [LibraryChange.Online]: [],
    [LibraryChange.Refresh]: [],
  };

  try {
    let [{ files, modified }, assets] = await Promise.all([nextFiles(), nextAssets()]);
    let fileIndex = 0;
    let assetIndex = 0;
    while (fileIndex < files.length || assetIndex < assets.length) {
      const asset = assets[assetIndex];
      const order =
        assetIndex === assets.length
          ? -1
          : fileIndex === files.length
            ? 1
            : compareUtf8(files[fileIndex], asset.originalPath);

      const change =
        order < 0
          ? LibraryChange.Import
          : order === 0
            ? changeOnDisk(asset, modified[fileIndex])
            : changeWhenMissing(asset);
      if (change) {
        const items = pending[change];
        items.push(order < 0 ? files[fileIndex] : asset.id);
        if (items.length === JOBS_LIBRARY_PAGINATION_SIZE) {
          pending[change] = [];
          yield [change, items];
        }
      }

      if (order >= 0 && ++assetIndex === assets.length) {
        assets = await nextAssets();
        assetIndex = 0;
      }

      if (order > 0 || ++fileIndex < files.length) {
        continue;
      }

      ({ files, modified } = await nextFiles());
      fileIndex = 0;
    }

    for (const change of Object.values(LibraryChange)) {
      if (pending[change].length > 0) {
        yield [change, pending[change]];
      }
    }
  } finally {
    await Promise.all([disk.return?.(), database.return?.()]);
  }
}

@Injectable()
export class LibraryService extends BaseService {
  private watchLibraries = false;
  private lock = false;
  private watchers: Record<string, () => Promise<void>> = {};

  @OnEvent({ name: 'ConfigInit', workers: [ImmichWorker.Microservices] })
  async onConfigInit({
    newConfig: {
      library: { watch, scan },
    },
  }: ArgOf<'ConfigInit'>) {
    // This ensures that library watching only occurs in one microservice
    this.lock = await this.databaseRepository.tryLock(DatabaseLock.Library);

    this.watchLibraries = this.lock && watch.enabled;

    if (this.lock) {
      this.cronRepository.create({
        name: CronJob.LibraryScan,
        expression: scan.cronExpression,
        onTick: () => handlePromiseError(this.jobRepository.queue({ name: JobName.LibraryScanQueueAll }), this.logger),
        start: scan.enabled,
      });
    }

    if (this.watchLibraries) {
      await this.watchAll();
    }
  }

  @OnEvent({ name: 'ConfigUpdate', server: true })
  async onConfigUpdate({ newConfig: { library } }: ArgOf<'ConfigUpdate'>) {
    if (!this.lock) {
      return;
    }

    this.cronRepository.update({
      name: CronJob.LibraryScan,
      expression: library.scan.cronExpression,
      start: library.scan.enabled,
    });

    if (library.watch.enabled === this.watchLibraries) {
      return;
    }

    // Watch configuration changed, update accordingly
    this.watchLibraries = library.watch.enabled;
    await (this.watchLibraries ? this.watchAll() : this.unwatchAll());
  }

  private async watch(id: string): Promise<boolean> {
    if (!this.watchLibraries) {
      return false;
    }

    const library = await this.findOrFail(id);
    if (library.importPaths.length === 0) {
      return false;
    }

    await this.unwatch(id);

    this.logger.log(`Starting to watch library ${library.id} with import path(s) ${library.importPaths}`);

    const matcher = this.storageRepository.createMatcher({
      pathsToCrawl: library.importPaths,
      exclusionPatterns: library.exclusionPatterns,
      includeHidden: false,
      extensions: mimeTypes.getSupportedFileExtensions(),
    });

    let _resolve: () => void;
    const ready$ = new Promise<void>((resolve) => (_resolve = resolve));

    const handler = async (event: string, path: string) => {
      if (matcher.includes(path)) {
        this.logger.debug(`File ${event} event received for ${path} in library ${library.id}`);
        await this.jobRepository.queue({
          name: JobName.LibrarySyncFiles,
          data: { libraryId: library.id, paths: [path] },
        });
      } else {
        this.logger.verbose(`Ignoring file ${event} event for ${path} in library ${library.id}`);
      }
    };

    const deletionHandler = async (path: string) => {
      this.logger.debug(`File unlink event received for ${path} in library ${library.id}`);
      await this.jobRepository.queue({
        name: JobName.LibraryRemoveAsset,
        data: { libraryId: library.id, paths: [path] },
      });
    };

    this.watchers[id] = this.storageRepository.watch(
      library.importPaths,
      {
        usePolling: false,
        ignoreInitial: true,
        ignored: library.exclusionPatterns,
        awaitWriteFinish: {
          stabilityThreshold: 5000,
          pollInterval: 1000,
        },
      },
      {
        onReady: () => _resolve(),
        onAdd: (path) => {
          return handlePromiseError(handler('add', path), this.logger);
        },
        onChange: (path) => {
          return handlePromiseError(handler('change', path), this.logger);
        },
        onUnlink: (path) => {
          return handlePromiseError(deletionHandler(path), this.logger);
        },
        onError: (error) => {
          this.logger.error(`Library watcher for library ${library.id} encountered error: ${error}`);
        },
      },
    );

    // Wait for the watcher to initialize before returning
    await ready$;

    return true;
  }

  async unwatch(id: string) {
    if (!Object.hasOwn(this.watchers, id)) {
      return;
    }

    await this.watchers[id]();
    delete this.watchers[id];
  }

  @OnEvent({ name: 'AppShutdown' })
  async onShutdown() {
    await this.unwatchAll();
  }

  private async unwatchAll() {
    if (!this.lock) {
      return false;
    }

    for (const id in this.watchers) {
      await this.unwatch(id);
    }
  }

  async watchAll() {
    if (!this.lock) {
      return false;
    }

    const libraries = await this.libraryRepository.getAll(false);
    for (const library of libraries) {
      await this.watch(library.id).catch((error: Error) =>
        this.logger.error(`Unable to watch library ${library.id}: ${error}`, error?.stack),
      );
    }
  }

  async getStatistics(id: string): Promise<LibraryStatsResponseDto> {
    const statistics = await this.libraryRepository.getStatistics(id);
    if (!statistics) {
      throw new BadRequestException(`Library ${id} not found`);
    }
    return statistics;
  }

  async get(id: string): Promise<LibraryResponseDto> {
    const library = await this.findOrFail(id);
    return mapLibrary(library);
  }

  async getAll(): Promise<LibraryResponseDto[]> {
    const libraries = await this.libraryRepository.getAll(false);
    return libraries.map((library) => mapLibrary(library));
  }

  @OnJob({ name: JobName.LibraryDeleteCheck, queue: QueueName.Library })
  async handleQueueCleanup(): Promise<JobStatus> {
    this.logger.log('Checking for any libraries pending deletion...');
    const pendingDeletions = await this.libraryRepository.getAllDeleted();
    if (pendingDeletions.length > 0) {
      const libraryString = pendingDeletions.length === 1 ? 'library' : 'libraries';
      this.logger.log(`Found ${pendingDeletions.length} ${libraryString} pending deletion, cleaning up...`);

      await this.jobRepository.queueAll(
        pendingDeletions.map((libraryToDelete) => ({ name: JobName.LibraryDelete, data: { id: libraryToDelete.id } })),
      );
    }

    return JobStatus.Success;
  }

  async create(dto: CreateLibraryDto): Promise<LibraryResponseDto> {
    const library = await this.libraryRepository.create({
      ownerId: dto.ownerId,
      name: dto.name ?? 'New External Library',
      importPaths: dto.importPaths ?? [],
      exclusionPatterns: dto.exclusionPatterns ?? [
        '**/@eaDir/**',
        '**/._*',
        '**/#recycle/**',
        '**/#snapshot/**',
        '**/.stversions/**',
        '**/.stfolder/**',
      ],
    });

    this.resourceRepository.send({ userIds: await this.userRepository.getAdminIds(), changed: [Resource.libraries()] });
    await this.eventRepository.emit('LibraryCreate');
    return mapLibrary(library);
  }

  @OnJob({ name: JobName.LibrarySyncFiles, queue: QueueName.Library })
  async handleSyncFiles(job: JobOf<JobName.LibrarySyncFiles>): Promise<JobStatus> {
    const library = await this.libraryRepository.get(job.libraryId);
    // We need to check if the library still exists as it could have been deleted after the scan was queued
    if (!library) {
      this.logger.debug(`Library ${job.libraryId} not found, skipping file import`);
      return JobStatus.Failed;
    }
    if (library.deletedAt) {
      this.logger.debug(`Library ${job.libraryId} is deleted, won't import assets into it`);
      return JobStatus.Failed;
    }

    if (this.isUploadLibrary(library.id)) {
      if (job.isTrash) {
        return this.syncUploadLibraryTrash(library.id, path.resolve(library.importPaths[0]));
      }
      return this.syncUploadLibraryFiles(library.ownerId, job);
    }

    const assetImports: Insertable<AssetTable>[] = [];
    await Promise.all(
      job.paths.map(async (path) => {
        try {
          const asset = await this.processEntity(path, library.ownerId, job.libraryId);
          assetImports.push(asset);
        } catch (error) {
          this.logger.error(`Error processing ${path} for library ${job.libraryId}: ${error}`);
        }
      }),
    );

    const assetIds = await this.assetRepository.createAll(assetImports);

    this.logger.log(`Imported ${assetIds.length} file(s) into library ${job.libraryId}`);

    await Promise.all(
      assetIds.map((id) => this.eventRepository.emit('AssetCreate', { asset: { id, ownerId: library.ownerId } })),
    );

    await this.queuePostSyncJobs(assetIds);

    return JobStatus.Success;
  }

  private isUploadLibrary(libraryId: string) {
    return this.configRepository.getEnv().storage.uploadLibraryId === libraryId;
  }

  // files are identified by their content, like uploads; only additional copies of a file are identified by their path
  private async syncUploadLibraryFiles(ownerId: string, { libraryId, paths, isChanged }: ILibraryFileJob) {
    for (let i = 0; i < paths.length; i += UPLOAD_LIBRARY_BATCH_SIZE) {
      const batch = paths.slice(i, i + UPLOAD_LIBRARY_BATCH_SIZE);
      // pending moves have to be read first, a move that finished in between is then found by its path
      const moving = new Set(await this.moveRepository.getPendingPaths(batch));
      const files = await this.assetRepository.getLibraryFilesByPath(libraryId, batch);
      const known = new Map(files.map((file) => [file.originalPath, file]));

      const importedIds: string[] = [];
      for (const path of batch) {
        const file = known.get(path);
        if (moving.has(path) || (file && !isChanged && file.checksumAlgorithm === ChecksumAlgorithm.sha1File)) {
          continue;
        }

        try {
          const id = await this.syncUploadLibraryFile(ownerId, libraryId, path, file?.id);
          if (id) {
            importedIds.push(id);
          }
        } catch (error: any) {
          this.logger.error(`Error processing ${path} for library ${libraryId}: ${error}`, error?.stack);
        }
      }

      await this.queuePostSyncJobs(importedIds);
    }

    return JobStatus.Success;
  }

  /** returns the id of the asset when its metadata has to be read */
  private async syncUploadLibraryFile(ownerId: string, libraryId: string, path: string, assetId?: string) {
    const checksum = await this.cryptoRepository.hashFile(path);
    const match = await this.assetRepository.getLibraryFileByChecksum(libraryId, checksum);
    const isCopy = !!match && match.id !== assetId;

    if (!assetId && isCopy && match.status !== AssetStatus.Deleted) {
      const isMoved = !(await this.storageRepository.checkFileExists(match.originalPath));
      if (isMoved) {
        this.logger.log(`Asset ${match.id} was moved from ${match.originalPath} to ${path}`);
        await this.assetRepository.update({
          id: match.id,
          originalPath: path,
          originalFileName: parse(path).base,
          isExternal: true,
        });
        await this.assetRepository.setLibraryFilesPresent([match.id]);
        return match.id;
      }
    }

    const identity = isCopy
      ? { checksum: this.cryptoRepository.hashSha1(`copy:${path}`), checksumAlgorithm: ChecksumAlgorithm.sha1Path }
      : { checksum, checksumAlgorithm: ChecksumAlgorithm.sha1File };

    if (assetId) {
      await this.assetRepository.update({ id: assetId, ...identity });
      return;
    }

    const asset = await this.processEntity(path, ownerId, libraryId);
    const [id] = await this.assetRepository.createAll([{ ...asset, ...identity }]);
    if (id) {
      await this.eventRepository.emit('AssetCreate', { asset: { id, ownerId } });
    }
    return id;
  }

  @OnEvent({ name: 'AssetTrashAll' })
  async onAssetTrashAll({ userId }: ArgOf<'AssetTrashAll'>) {
    await this.onUploadLibraryTrashChange(userId);
  }

  @OnEvent({ name: 'AssetRestoreAll' })
  async onAssetRestoreAll({ userId }: ArgOf<'AssetRestoreAll'>) {
    await this.onUploadLibraryTrashChange(userId);
  }

  private async onUploadLibraryTrashChange(userId: string) {
    const library = await this.getUploadLibrary(userId);
    if (library) {
      await this.queueUploadLibraryTrash(library.id);
    }
  }

  private async queueUploadLibraryTrash(libraryId: string) {
    if (this.configRepository.getEnv().storage.uploadLibraryTrash) {
      await this.jobRepository.queue({ name: JobName.LibrarySyncFiles, data: { libraryId, paths: [], isTrash: true } });
    }
  }

  // files of trashed photos are moved to the trash of the share, files of restored photos back to where they were
  private async syncUploadLibraryTrash(libraryId: string, importPath: string) {
    const { uploadLibraryTrash: trashPath } = this.configRepository.getEnv().storage;
    if (!trashPath) {
      return JobStatus.Skipped;
    }

    for (const { id } of await this.assetRepository.getLibraryTrashChanges(libraryId)) {
      await this.databaseRepository.withLock(DatabaseLock.StorageTemplateMigration, async () => {
        const [file] = await this.assetRepository.getLibraryTrashChanges(libraryId, id);
        if (!file || !file.originalPath.startsWith(`${importPath}/`)) {
          return;
        }

        try {
          if (!file.isOffline) {
            await this.moveToLibraryTrash(importPath, trashPath, file.originalPath);
            await this.assetRepository.updateAll([id], { isOffline: true });
          } else if (await this.restoreFromLibraryTrash(importPath, trashPath, file)) {
            await this.assetRepository.setLibraryFilesPresent([id]);
          } else {
            this.logger.warn(`Unable to restore ${file.originalPath}, it is not in the trash of the library`);
            await this.assetRepository.updateAll([id], { deletedAt: new Date(), status: AssetStatus.Trashed });
          }
        } catch (error: any) {
          this.logger.error(`Error moving ${file.originalPath} to or from the trash: ${error}`, error?.stack);
        }
      });
    }

    return JobStatus.Success;
  }

  private async restoreFromLibraryTrash(
    importPath: string,
    trashPath: string,
    { originalPath, checksum, checksumAlgorithm }: LibraryFile,
  ) {
    if (await this.storageRepository.checkFileExists(originalPath)) {
      return true;
    }

    const { dir, base } = parse(path.join(trashPath, path.relative(importPath, originalPath)));
    const names = (await this.storageRepository.checkFileExists(dir)) ? await this.storageRepository.readdir(dir) : [];
    const candidates = names.filter(
      (name) =>
        name === base || (name.endsWith(` of ${base}`) && /^Copy #\d+$/.test(name.slice(0, -` of ${base}`.length))),
    );
    for (const name of candidates.toReversed()) {
      const source = path.join(dir, name);
      if (checksumAlgorithm === ChecksumAlgorithm.sha1File) {
        const actual = await this.cryptoRepository.hashFile(source);
        if (!actual.equals(checksum)) {
          continue;
        }
      }

      await this.moveLibraryFile(source, originalPath);
      const sidecar = path.join(dir, `${name}.xmp`);
      const hasSidecar = await this.storageRepository.checkFileExists(sidecar);
      if (hasSidecar && !(await this.storageRepository.checkFileExists(`${originalPath}.xmp`))) {
        await this.moveLibraryFile(sidecar, `${originalPath}.xmp`);
      }
      return true;
    }
    return false;
  }

  private async stackRawFiles(ownerId: string, libraryId: string) {
    const rawExtensions = [...mimeTypes.rawExtensions, '.tif', '.tiff'];
    const groups = await this.assetRepository.getUnstackedRawFiles(libraryId, rawExtensions);
    const stackedIds = new Set<string>();
    for (const ids of groups) {
      if (ids.some((id) => stackedIds.has(id))) {
        continue;
      }
      await this.stackRepository.create({ ownerId }, ids);
      for (const id of ids) {
        stackedIds.add(id);
      }
    }

    if (stackedIds.size === 0) {
      return;
    }

    this.logger.log(`Stacked ${stackedIds.size} photo and RAW files of library ${libraryId}`);
    this.resourceRepository.send({ userIds: [ownerId], changed: [Resource.stacks(), Resource.assets()] });
  }

  private async getUnidentifiedPaths(libraryId: string) {
    const files = await this.assetRepository.getLibraryFilesByPathChecksum(libraryId);
    return files
      .filter(({ originalPath, checksum }) => this.cryptoRepository.hashSha1(`path:${originalPath}`).equals(checksum))
      .map(({ originalPath }) => originalPath);
  }

  private async hasUnavailableImportPath(importPaths: string[], validImportPaths: string[]) {
    if (validImportPaths.length < importPaths.length) {
      return true;
    }
    const entries = await Promise.all(validImportPaths.map((importPath) => this.storageRepository.readdir(importPath)));
    return entries.some((names) => names.length === 0);
  }

  private async validateImportPath(importPath: string): Promise<ValidateLibraryImportPathResponseDto> {
    const validation = new ValidateLibraryImportPathResponseDto();
    validation.importPath = importPath;
    validation.isValid = false;

    if (StorageCore.isImmichPath(importPath)) {
      validation.message = 'Cannot use media upload folder for external libraries';
      return validation;
    }

    if (!isAbsolute(importPath)) {
      validation.message = `Import path must be absolute, try ${path.resolve(importPath)}`;
      return validation;
    }

    try {
      const stat = await this.storageRepository.stat(importPath);
      if (!stat.isDirectory()) {
        validation.message = 'Not a directory';
        return validation;
      }
    } catch (error: any) {
      if (error.code === 'ENOENT') {
        validation.message = 'Path does not exist (ENOENT)';
        return validation;
      }
      validation.message = String(error);
      return validation;
    }

    const isAccess = await this.storageRepository.checkFileExists(importPath, R_OK);

    if (!isAccess) {
      validation.message = 'Lacking read permission for folder';
      return validation;
    }

    validation.isValid = true;
    return validation;
  }

  async validate(id: string, dto: ValidateLibraryDto): Promise<ValidateLibraryResponseDto> {
    const importPaths = await Promise.all(
      (dto.importPaths || []).map((importPath) => this.validateImportPath(importPath)),
    );
    return { importPaths };
  }

  async update(id: string, dto: UpdateLibraryDto): Promise<LibraryResponseDto> {
    await this.findOrFail(id);

    if (dto.importPaths) {
      const validation = await this.validate(id, { importPaths: dto.importPaths });
      if (validation.importPaths) {
        for (const path of validation.importPaths) {
          if (!path.isValid) {
            throw new BadRequestException(`Invalid import path: ${path.message}`);
          }
        }
      }
    }

    const library = await this.libraryRepository.update(id, dto);
    this.resourceRepository.send({
      userIds: await this.userRepository.getAdminIds(),
      changed: [Resource.library({ id })],
    });
    await this.eventRepository.emit('LibraryUpdate');
    return mapLibrary(library);
  }

  async delete(id: string) {
    await this.findOrFail(id);

    if (this.watchLibraries) {
      await this.unwatch(id);
    }

    await this.libraryRepository.softDelete(id);
    this.resourceRepository.send({
      userIds: await this.userRepository.getAdminIds(),
      deleted: [Resource.library({ id })],
    });
    await this.jobRepository.queue({ name: JobName.LibraryDelete, data: { id } });

    await this.eventRepository.emit('LibraryDelete');
  }

  @OnJob({ name: JobName.LibraryDelete, queue: QueueName.Library })
  async handleDeleteLibrary(job: JobOf<JobName.LibraryDelete>): Promise<JobStatus> {
    const libraryId = job.id;

    await this.assetRepository.updateByLibraryId(libraryId, { deletedAt: new Date() });

    this.logger.debug(`Will delete all assets in library ${libraryId}`);
    let hasAssets = false;
    for await (const assets of batched(
      this.libraryRepository.streamAssetIds(libraryId),
      JOBS_LIBRARY_PAGINATION_SIZE,
    )) {
      this.logger.debug(`Queueing deletion of ${assets.length} asset(s) in library ${libraryId}`);
      await this.jobRepository.queueAll(
        assets.map((asset) => ({ name: JobName.AssetDelete, data: { id: asset.id, deleteOnDisk: false } })),
      );
      hasAssets = true;
    }

    if (!hasAssets) {
      this.logger.log(`Deleting library ${libraryId}`);
      await this.libraryRepository.delete(libraryId);
    }

    return JobStatus.Success;
  }

  private async queueUploadLibraryFiles(libraryId: string, paths: string[], isChanged?: boolean) {
    for (let i = 0; i < paths.length; i += UPLOAD_LIBRARY_JOB_SIZE) {
      await this.jobRepository.queue({
        name: JobName.LibrarySyncFiles,
        data: { libraryId, paths: paths.slice(i, i + UPLOAD_LIBRARY_JOB_SIZE), isChanged },
      });
    }
  }

  private async processEntity(filePath: string, ownerId: string, libraryId: string) {
    const assetPath = path.normalize(filePath);
    const stat = await this.storageRepository.stat(assetPath);

    return {
      ownerId,
      libraryId,
      checksum: this.cryptoRepository.hashSha1(`path:${assetPath}`),
      checksumAlgorithm: ChecksumAlgorithm.sha1Path,
      originalPath: assetPath,

      fileCreatedAt: stat.mtime,
      fileModifiedAt: stat.mtime,
      localDateTime: stat.mtime,
      type: mimeTypes.isVideo(assetPath) ? AssetType.Video : AssetType.Image,
      originalFileName: parse(assetPath).base,
      isExternal: true,
      livePhotoVideoId: null,
    };
  }

  async queuePostSyncJobs(assetIds: string[]) {
    this.logger.debug(`Queuing sidecar discovery for ${assetIds.length} asset(s)`);

    // We queue a sidecar discovery which, in turn, queues metadata extraction
    await this.jobRepository.queueAll(
      assetIds.map((assetId) => ({
        name: JobName.SidecarCheck,
        data: { id: assetId, source: 'upload' },
      })),
    );
  }

  async queueScan(id: string) {
    await this.findOrFail(id);

    this.logger.log(`Starting to scan library ${id}`);

    await this.jobRepository.queue({
      name: JobName.LibrarySyncFilesQueueAll,
      data: {
        id,
      },
    });
  }

  @OnJob({ name: JobName.LibraryScanQueueAll, queue: QueueName.Library })
  async handleQueueScanAll(): Promise<JobStatus> {
    this.logger.log(`Initiating scan of all external libraries...`);

    await this.jobRepository.queue({ name: JobName.LibraryDeleteCheck, data: {} });

    const libraries = await this.libraryRepository.getAll(true);

    await this.jobRepository.queueAll(
      libraries.map((library) => ({
        name: JobName.LibrarySyncFilesQueueAll,
        data: {
          id: library.id,
        },
      })),
    );

    return JobStatus.Success;
  }

  @OnJob({ name: JobName.LibrarySyncFilesQueueAll, queue: QueueName.Library })
  async handleQueueSyncFiles(job: JobOf<JobName.LibrarySyncFilesQueueAll>): Promise<JobStatus> {
    const library = await this.libraryRepository.get(job.id);
    if (!library) {
      this.logger.debug(`Library ${job.id} not found, skipping refresh`);
      return JobStatus.Skipped;
    }

    this.logger.debug(`Validating import paths for library ${library.id}...`);

    const validImportPaths: string[] = [];

    for (const importPath of library.importPaths) {
      const validation = await this.validateImportPath(importPath);
      if (validation.isValid) {
        validImportPaths.push(path.normalize(importPath));
      } else {
        this.logger.warn(`Skipping invalid import path: ${importPath}. Reason: ${validation.message}`);
      }
    }

    if (validImportPaths.length === 0) {
      this.logger.warn(`No valid import paths found for library ${library.id}`);
    }

    const isUploadLibrary = this.isUploadLibrary(library.id);
    if (isUploadLibrary && (await this.hasUnavailableImportPath(library.importPaths, validImportPaths))) {
      this.logger.error(`Skipping scan of library ${library.id} because an import path is unavailable or empty`);
      return JobStatus.Failed;
    }

    const imports: string[] = [];
    const startedAt = new Date();
    const files = this.storageRepository.walkOrdered({
      pathsToCrawl: validImportPaths,
      includeHidden: false,
      exclusionPatterns: library.exclusionPatterns,
    });
    const assets = this.assetRepository.streamLibraryScan(library.id);

    this.logger.log(`Starting scan of ${validImportPaths.length} import path(s) for library ${library.id}`);

    const counts: Record<LibraryChange, number> = {
      [LibraryChange.Import]: 0,
      [LibraryChange.Offline]: 0,
      [LibraryChange.Online]: 0,
      [LibraryChange.Refresh]: 0,
    };

    for await (const [change, items] of diffLibrary(files, assets)) {
      counts[change] += items.length;
      switch (change) {
        case LibraryChange.Import: {
          if (isUploadLibrary) {
            // wait until missing files are marked offline, otherwise a moved file could be marked offline afterwards
            imports.push(...items);
            break;
          }
          await this.jobRepository.queue({
            name: JobName.LibrarySyncFiles,
            data: { libraryId: library.id, paths: items },
          });
          break;
        }
        case LibraryChange.Offline: {
          if (isUploadLibrary) {
            await this.assetRepository.setLibraryFilesMissing(items, startedAt);
            break;
          }
          await this.assetRepository.setOffline(items, startedAt);
          break;
        }
        case LibraryChange.Online: {
          if (isUploadLibrary) {
            await this.assetRepository.setLibraryFilesPresent(items);
            break;
          }
          await this.assetRepository.setOnline(items);
          break;
        }
        case LibraryChange.Refresh: {
          await this.queuePostSyncJobs(items);
          if (isUploadLibrary) {
            await this.queueUploadLibraryFiles(library.id, await this.assetRepository.getOriginalPaths(items), true);
          }
          break;
        }
      }
    }

    if (isUploadLibrary) {
      await this.queueUploadLibraryTrash(library.id);
      await this.stackRawFiles(library.ownerId, library.id);
      await this.queueUploadLibraryFiles(library.id, imports);
      await this.queueUploadLibraryFiles(library.id, await this.getUnidentifiedPaths(library.id));
    }

    this.logger.log(
      `Finished scan of library ${library.id}: queued ${counts[LibraryChange.Import]} file(s) for import, offlined ${counts[LibraryChange.Offline]}, onlined ${counts[LibraryChange.Online]} and refreshed ${counts[LibraryChange.Refresh]} asset(s)`,
    );

    await this.libraryRepository.update(job.id, { refreshedAt: new Date() });

    return JobStatus.Success;
  }

  @OnJob({ name: JobName.LibraryRemoveAsset, queue: QueueName.Library })
  async handleAssetRemoval(job: JobOf<JobName.LibraryRemoveAsset>): Promise<JobStatus> {
    this.logger.verbose(`Offlining asset(s) ${job.paths} from library ${job.libraryId}`);
    for (const assetPath of job.paths) {
      const asset = await this.assetRepository.getByLibraryIdAndOriginalPath(job.libraryId, assetPath);
      if (asset) {
        await this.assetRepository.setOffline([asset.id], new Date());
      }
    }

    return JobStatus.Success;
  }

  private findOrFail(id: string) {
    return findOrFail(() => this.libraryRepository.get(id), 'Library');
  }
}
