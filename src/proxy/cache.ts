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
  /**
   * 该次回源开始时的失效水位。若回源期间又确认了更新的失效边界
   * （当前水位 > epoch），结果视为越过边界，放弃写入缓存并返回 null。
   */
  epoch?: number;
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
  /** 串行化磁盘写入：并发 put/失效清理由内存态的最终一致状态覆盖，避免旧快照后写。 */
  private persistChain: Promise<void> = Promise.resolve();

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

  readBody(assetId: string): Buffer | null {
    const entry = this.meta.entries[assetId];
    if (!entry) return null;
    try {
      return readFileSync(join(this.cacheDir, entry.bodyFile));
    } catch {
      return null;
    }
  }

  async put(input: PutEntryInput): Promise<StoredEntry | null> {
    // 失效 epoch 栅栏：回源期间边界已推进 -> 此结果是“晚到旧结果”，绝不写入新缓存。
    if (input.epoch !== undefined && this.invalidationWatermark(input.assetId) > input.epoch) {
      return null;
    }
    // body 文件按唯一名字落盘：同一素材的并发/晚到写入不会互相覆盖。
    const bodyFile = join('body', `${safeAssetFile(input.assetId)}.${Date.now()}.${Math.random().toString(36).slice(2, 8)}.body`);
    await writeBufferAtomic(join(this.cacheDir, bodyFile), input.body);
    // 写入磁盘期间边界可能又推进了：再次检查，避免把越过边界的旧结果登记为新条目。
    if (input.epoch !== undefined && this.invalidationWatermark(input.assetId) > input.epoch) {
      try { rmSync(join(this.cacheDir, bodyFile), { force: true }); } catch { /* ignore */ }
      return null;
    }
    const entry: StoredEntry = {
      assetId: input.assetId,
      revision: input.revision,
      contentType: input.contentType || 'application/octet-stream',
      fetchedAt: input.fetchedAt ?? Date.now(),
      size: input.body.length,
      bodyFile,
    };
    const previous = this.meta.entries[input.assetId];
    this.meta.entries[input.assetId] = entry;
    await this.persist();
    // 仅替换成功后清掉被替代的旧 body，避免磁盘泄漏。
    if (previous && previous.bodyFile !== bodyFile) {
      try { rmSync(join(this.cacheDir, previous.bodyFile), { force: true }); } catch { /* ignore */ }
    }
    return entry;
  }

  /**
   * 应用发布器下发的失效记录。只推进更高的 epoch；
   * 一旦某素材出现新边界，删除其缓存条目（若存在）。返回被清除的素材 id。
   * 返回前磁盘水位已落盘，保证重启后不会读回旧条目。
   */
  async applyInvalidations(records: InvalidationRecord[]): Promise<string[]> {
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
    if (changed) await this.persist();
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

  /** 测试/运维用：清空全部缓存（保留失效水位）。返回时磁盘已落盘。 */
  async clearEntries(): Promise<void> {
    for (const id of Object.keys(this.meta.entries)) this.purgeEntryFiles(id);
    this.meta.entries = {};
    await this.persist();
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

  /**
   * 串行落盘并写入“落地时刻”的 meta 快照：每次任务在真正执行时才序列化，
   * 因此并发 put/失效清理之间不会出现旧快照覆盖新快照；await 返回时已落盘。
   */
  private persist(): Promise<void> {
    this.persistChain = this.persistChain
      .catch(() => undefined)
      .then(async () => {
        await writeJsonAtomic(this.metaFile, this.meta);
      })
      .catch(() => undefined);
    return this.persistChain;
  }
}
