import { existsSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import type { InvalidationRecord, ProxyCacheEntryReport } from '../shared/types.ts';
import { readJsonFile, safeAssetFile, writeBufferAtomic, writeJsonAtomic } from '../shared/util.ts';

interface StoredEntry {
  assetId: string;
  revision: number;
  contentType: string;
  fetchedAt: number;
  size: number;
  bodyFile: string;
}

interface CacheMetaFile {
  version: 1;
  invalidations: Record<string, number>;
  entries: Record<string, StoredEntry>;
}

export interface PutEntryInput {
  assetId: string;
  revision: number;
  contentType: string;
  body: Buffer;
  fetchedAt?: number;
}

/**
 * 代理本地磁盘缓存：
 * - 缓存按 assetId 组织，多个路径指向同一素材时共享同一份；
 * - 元数据 + body 分离，全部原子写，代理重启后缓存仍在；
 * - invalidations[assetId] 是已应用的失效 epoch 水位；
 * - 收到失效边界时立即删除对应素材条目（epoch 栅栏：旧副本绝不跨边界复用）。
 */
export class CacheStore {
  private readonly cacheDir: string;
  private metaFile: string;
  private meta: CacheMetaFile;

  constructor(cacheDir: string) {
    this.cacheDir = cacheDir;
    this.metaFile = join(cacheDir, 'cache-meta.json');
    const loaded = readJsonFile<CacheMetaFile>(this.metaFile);
    this.meta =
      loaded && loaded.version === 1 && loaded.entries && loaded.invalidations
        ? loaded
        : { version: 1, invalidations: {}, entries: {} };
  }

  getEntry(assetId: string): StoredEntry | null {
    return this.meta.entries[assetId] ?? null;
  }

  /**
   * 判断某素材是否存在“相对给定 TTL 仍新鲜”的缓存条目（预热闸门与心跳上报共用口径）。
   * 注意：是否越过失效边界由 invalidationMap 的水位另行判定。
   */
  hasFreshEntry(assetId: string, ttlSeconds: number, now: number = Date.now()): StoredEntry | null {
    const entry = this.meta.entries[assetId];
    if (!entry) return null;
    if (now - entry.fetchedAt > ttlSeconds * 1000) return null;
    return entry;
  }

  readBody(assetId: string): Buffer | null {
    const entry = this.meta.entries[assetId];
    if (!entry) return null;
    try {
      return readFileSync(join(this.cacheDir, entry.bodyFile));
    } catch {
      return null;
    }
  }

  async put(input: PutEntryInput): Promise<StoredEntry> {
    const bodyFile = join('body', `${safeAssetFile(input.assetId)}.body`);
    await writeBufferAtomic(join(this.cacheDir, bodyFile), input.body);
    const entry: StoredEntry = {
      assetId: input.assetId,
      revision: input.revision,
      contentType: input.contentType || 'application/octet-stream',
      fetchedAt: input.fetchedAt ?? Date.now(),
      size: input.body.length,
      bodyFile,
    };
    this.meta.entries[input.assetId] = entry;
    await this.persist();
    return entry;
  }

  /**
   * 应用发布器下发的失效记录。只推进更高的 epoch；
   * 一旦某素材出现新边界，删除其缓存条目（若存在）。返回被清除的素材 id。
   */
  applyInvalidations(records: InvalidationRecord[]): string[] {
    const purged: string[] = [];
    let changed = false;
    for (const rec of records) {
      const watermark = this.meta.invalidations[rec.assetId] ?? 0;
      if (rec.epoch <= watermark) continue;
      this.meta.invalidations[rec.assetId] = rec.epoch;
      changed = true;
      if (this.meta.entries[rec.assetId]) {
        this.purgeEntryFiles(rec.assetId);
        delete this.meta.entries[rec.assetId];
        purged.push(rec.assetId);
      }
    }
    if (changed) void this.persist();
    return purged;
  }

  invalidationWatermark(assetId: string): number {
    return this.meta.invalidations[assetId] ?? 0;
  }

  invalidationMap(): Record<string, number> {
    return { ...this.meta.invalidations };
  }

  report(): { entries: ProxyCacheEntryReport[]; invalidations: Record<string, number> } {
    return {
      entries: Object.values(this.meta.entries).map((e) => ({
        assetId: e.assetId,
        revision: e.revision,
        fetchedAt: e.fetchedAt,
        size: e.size,
      })),
      invalidations: this.invalidationMap(),
    };
  }

  /** 测试/运维用：清空全部缓存（保留失效水位）。 */
  clearEntries(): void {
    for (const id of Object.keys(this.meta.entries)) this.purgeEntryFiles(id);
    this.meta.entries = {};
    void this.persist();
  }

  private purgeEntryFiles(assetId: string): void {
    const entry = this.meta.entries[assetId];
    if (!entry) return;
    const bodyPath = join(this.cacheDir, entry.bodyFile);
    try {
      if (existsSync(bodyPath)) rmSync(bodyPath, { force: true });
    } catch {
      //  body 删除失败不阻塞元数据清除；下次写入会覆盖同名文件。
    }
  }

  private async persist(): Promise<void> {
    await writeJsonAtomic(this.metaFile, this.meta).catch(() => undefined);
  }
}
