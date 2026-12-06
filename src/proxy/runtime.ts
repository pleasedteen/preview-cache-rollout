import { mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  AppliedConfig,
  HeartbeatRequest,
  HeartbeatResponse,
  PreheatItem,
  ProxyPreheatReport,
  ProxyStats,
  ReadRecord,
  RouteSpec,
} from '../shared/types.ts';
import { httpJson, matchRoute, readJsonFile, sleep, writeJsonAtomic } from '../shared/util.ts';
import { CacheStore } from './cache.ts';

export interface ProxyRuntimeOptions {
  proxyId: string;
  port: number;
  publisherUrl: string;
  upstreamUrl: string;
  cacheDir: string;
  pollMs: number;
  applyDelayMs: number;
}

interface OriginResult {
  assetId: string;
  revision: number;
  contentType: string;
  body: Buffer;
  fetchedAt: number;
}

interface AssetRead extends OriginResult {
  cache: 'HIT' | 'MISS' | 'STALE';
  ageMs: number;
}

/** 持久化到磁盘的预热任务：代理/发布器重启后可接着跑、复用仍有效的预热结果。 */
interface StoredPreheatJob {
  configVersion: string;
  batchIndex: number;
  items: PreheatItem[];
  startedAt: number;
  updatedAt: number;
}

/** 后台预热两轮之间的间隔：到期/失效的素材会在该粒度上被重新准备。 */
const PREHEAT_LOOP_MS = 300;
const READ_RING_MAX = 300;

/**
 * 代理运行时：
 * - config 是不可变整体替换的引用；每个请求在接入时取一次快照，
 *   之后路由/TTL 都用该快照，配置切换绝不等待在途回源；
 * - 缓存按素材共享，TTL 由接入时的路由规则计算；
 * - 失效 epoch 水位在对账时推进并清除旧条目，构成跨重启的失效边界；
 * - 所有读取都记录 HIT/MISS/STALE 并通过响应头与 /__proxy/reads 暴露。
 */
export class ProxyRuntime {
  readonly configFile: string;
  config: AppliedConfig;
  /** 实际监听端口；--port 0 时由 main 在 listen 后回填。 */
  port: number;
  readonly cache: CacheStore;
  readonly stats: ProxyStats = { hits: 0, misses: 0, stale: 0, errors: 0, noRoute: 0 };
  private readonly reads: ReadRecord[] = [];
  private readonly startedAt = Date.now();
  private readonly inFlight = new Map<string, Promise<OriginResult>>();
  private loopTimer: ReturnType<typeof setTimeout> | null = null;
  private syncing = false;
  private stopped = false;
  private lastSyncAt = 0;
  private lastSyncError: string | null = null;
  private lastCommand: string | null = null;
  /** 当前预热任务（null 表示无预热）；持久化在 preheat-job.json，重启后接着跑。 */
  private preheatJob: StoredPreheatJob | null = null;
  private preheatRunning = false;
  private preheatTimer: ReturnType<typeof setTimeout> | null = null;
  /** 发布器在心跳响应中给出的、预热素材的全局失效水位（assetId -> epoch）。 */
  private preheatWatermarks: Record<string, number> = {};
  private readonly preheatFile: string;
  private readonly opts: ProxyRuntimeOptions;

  constructor(opts: ProxyRuntimeOptions) {
    this.opts = opts;
    mkdirSync(opts.cacheDir, { recursive: true });
    this.port = opts.port;
    this.configFile = join(opts.cacheDir, 'applied-config.json');
    this.preheatFile = join(opts.cacheDir, 'preheat-job.json');
    this.cache = new CacheStore(opts.cacheDir);
    const loaded = readJsonFile<AppliedConfig>(this.configFile);
    this.config = loaded && typeof loaded.configVersion === 'string' && Array.isArray(loaded.routes)
      ? loaded
      : { configVersion: 'empty', routes: [] };
    const job = readJsonFile<StoredPreheatJob>(this.preheatFile);
    if (job && typeof job.configVersion === 'string' && Array.isArray(job.items)) {
      this.preheatJob = job;
    }
  }

  /** 启动对账一次（先落实失效边界/命令），再开启周期对账；若磁盘上有未完成预热则续跑。 */
  async start(): Promise<void> {
    await this.syncOnce();
    if (this.preheatJob) this.kickPreheat();
    this.scheduleNext(50);
  }

  stop(): void {
    this.stopped = true;
    if (this.loopTimer) clearTimeout(this.loopTimer);
    if (this.preheatTimer) clearTimeout(this.preheatTimer);
  }

  getStatus(): Record<string, unknown> {
    return {
      proxyId: this.opts.proxyId,
      pid: process.pid,
      uptimeMs: Date.now() - this.startedAt,
      pollMs: this.opts.pollMs,
      applyDelayMs: this.opts.applyDelayMs,
      publisherUrl: this.opts.publisherUrl,
      upstreamUrl: this.opts.upstreamUrl,
      cacheDir: this.opts.cacheDir,
      config: this.config,
      lastSyncAt: this.lastSyncAt,
      lastSyncAgoMs: this.lastSyncAt ? Date.now() - this.lastSyncAt : null,
      lastSyncError: this.lastSyncError,
      lastCommand: this.lastCommand,
      invalidations: this.cache.invalidationMap(),
      cacheEntries: this.cache.report().entries,
      preheat: this.preheatReport(),
      stats: { ...this.stats },
      readsCount: this.reads.length,
    };
  }

  getReads(limit: number): ReadRecord[] {
    return this.reads.slice(-limit).reverse();
  }

  private scheduleNext(delayMs?: number): void {
    if (this.stopped) return;
    this.loopTimer = setTimeout(() => {
      void this.syncOnce().finally(() => this.scheduleNext());
    }, delayMs ?? this.opts.pollMs);
  }

  /** 与发布器对账：上报实际配置/缓存，接收命令与失效记录。 */
  async syncOnce(): Promise<void> {
    if (this.syncing || this.stopped) return;
    this.syncing = true;
    try {
      const hb: HeartbeatRequest = {
        proxyId: this.opts.proxyId,
        pid: process.pid,
        port: this.port,
        baseUrl: `http://127.0.0.1:${this.port}`,
        applied: this.config,
        cache: this.cache.report(),
        stats: { ...this.stats },
        uptimeMs: Date.now() - this.startedAt,
        preheat: this.preheatReport(),
      };
      const { status, data } = await httpJson<HeartbeatResponse>(
        'POST',
        `${this.opts.publisherUrl}/control/heartbeat`,
        hb,
        5_000,
      );
      if (status !== 200) throw new Error(`publisher heartbeat HTTP ${status}`);
      const resp = data as HeartbeatResponse;
      this.lastSyncAt = Date.now();
      this.lastSyncError = null;

      const purged = this.cache.applyInvalidations(resp.invalidations ?? []);
      if (purged.length > 0) {
        console.log(`[proxy ${this.opts.proxyId}] 失效边界生效，清除缓存素材: ${purged.join(', ')}`);
      }
      // 记录发布器侧预热素材的全局失效水位：已见到但本地尚未追平的边界会让预热判定为未就绪。
      this.preheatWatermarks = resp.preheat?.watermarks ? { ...resp.preheat.watermarks } : {};

      const cmd = resp.command;
      if (cmd.kind === 'preheat') {
        // 预热命令不改变生效配置：只安排后台按目标 TTL 备齐素材，可重复下发、可跨重启续跑。
        this.acceptPreheatJob(cmd.configVersion, cmd.batchIndex, cmd.items);
      } else if ((cmd.kind === 'apply' || cmd.kind === 'rollback') && cmd.config.configVersion !== this.config.configVersion) {
        // 模拟代理侧启用延迟：延迟期间旧配置仍在服务，切换在赋值那一刻原子生效。
        if (this.opts.applyDelayMs > 0) await sleep(this.opts.applyDelayMs);
        const next: AppliedConfig = {
          configVersion: cmd.config.configVersion,
          routes: cmd.config.routes.map((r) => ({ ...r })),
          releaseId: cmd.config.releaseId,
          targetVersion: cmd.config.targetVersion,
        };
        this.config = next;
        await writeJsonAtomic(this.configFile, next);
        // 已真正切到预热目标（或回退离开）：预热任务结束，未完成的也不再需要。
        this.clearPreheatJob(next.configVersion);
        this.lastCommand = `${cmd.kind}:${next.configVersion}`;
        console.log(
          `[proxy ${this.opts.proxyId}] 配置生效 ${next.configVersion} target=${next.targetVersion ?? '-'} routes=${next.routes.length}`,
        );
      }
      // 自愈：每次成功对账后，若仍持有（磁盘恢复或命令下发的）预热任务，确保后台轮询在跑。
      if (this.preheatJob) this.kickPreheat();
    } catch (err) {
      this.lastSyncError = (err as Error).message;
      // 发布器不可达时不影响接请求：继续使用内存/磁盘上的当前配置与缓存。
    } finally {
      this.syncing = false;
    }
  }

  // ---------------- 批次预热（不切换生效配置） ----------------

  /** 接受/刷新预热任务。同一目标版本的重复命令只更新清单；新版本则整体替换。 */
  private acceptPreheatJob(configVersion: string, batchIndex: number, items: PreheatItem[]): void {
    const existing = this.preheatJob;
    if (existing && existing.configVersion === configVersion) {
      const same =
        existing.items.length === items.length &&
        existing.items.every((it, i) => it.assetId === items[i]?.assetId && it.ttlSeconds === items[i]?.ttlSeconds);
      if (same) {
        this.kickPreheat();
        return;
      }
    }
    const now = Date.now();
    this.preheatJob = {
      configVersion,
      batchIndex,
      items: items.map((it) => ({ ...it })),
      startedAt: existing?.configVersion === configVersion ? existing.startedAt : now,
      updatedAt: now,
    };
    void this.persistPreheatJob();
    console.log(
      `[proxy ${this.opts.proxyId}] 预热任务 ${configVersion}（批次 ${batchIndex}）：${items
        .map((i) => i.assetId)
        .join(', ')}`,
    );
    this.kickPreheat();
  }

  /** 配置已切换后清理预热任务；仅当任务属于该配置版本时才删除，避免误删新任务。 */
  private clearPreheatJob(switchedConfigVersion: string): void {
    if (!this.preheatJob) return;
    if (this.preheatJob.configVersion !== switchedConfigVersion) return;
    this.preheatJob = null;
    if (this.preheatTimer) {
      clearTimeout(this.preheatTimer);
      this.preheatTimer = null;
    }
    this.preheatRunning = false;
    try {
      rmSync(this.preheatFile, { force: true });
    } catch {
      // 清理失败不阻塞切换。
    }
    console.log(`[proxy ${this.opts.proxyId}] 预热任务结束（配置已切到 ${switchedConfigVersion}）`);
  }

  private async persistPreheatJob(): Promise<void> {
    if (this.preheatJob) await writeJsonAtomic(this.preheatFile, this.preheatJob);
  }

  /** 启动后台预热轮询（带重入保护）；每轮把缺失/过期/被失效的素材重新回源备齐。 */
  private kickPreheat(): void {
    if (this.stopped || !this.preheatJob) return;
    if (this.preheatRunning) return;
    this.preheatRunning = true;
    void this.runPreheatPass()
      .catch((err) => {
        this.lastSyncError = `preheat: ${(err as Error).message}`;
      })
      .finally(() => {
        this.preheatRunning = false;
        if (this.stopped || !this.preheatJob) return;
        this.preheatTimer = setTimeout(() => this.kickPreheat(), PREHEAT_LOOP_MS);
      });
  }

  /** 一轮预热：逐个素材核对 TTL 与失效水位，只回源真正需要重新准备的素材。 */
  private async runPreheatPass(): Promise<void> {
    const job = this.preheatJob;
    if (!job) return;
    let changed = false;
    for (const item of job.items) {
      if (this.stopped || this.preheatJob !== job) return;
      // 已有仍在 TTL 内的副本即复用；失效边界已在对账时删除旧条目，因此缺失自然触发重备。
      if (this.cache.hasFreshEntry(item.assetId, item.ttlSeconds)) continue;
      try {
        await this.fetchFromOrigin(item.assetId); // 与请求路径共用单飞，避免与真实读取重复回源
        changed = true;
      } catch (err) {
        // 慢回源/上游故障：下一轮继续重试；预热期间旧版缓存与旧配置照常服务。
        console.log(
          `[proxy ${this.opts.proxyId}] 预热 ${item.assetId} 暂时失败，下轮重试: ${(err as Error).message}`,
        );
      }
    }
    if (changed) {
      job.updatedAt = Date.now();
      await this.persistPreheatJob();
    }
  }

  /** 构造随心跳上报的预热进度（无任务时为 null）。 */
  private preheatReport(): ProxyPreheatReport | null {
    const job = this.preheatJob;
    if (!job) return null;
    const now = Date.now();
    let ready = true;
    const items = job.items.map((item) => {
      // 就绪 = 存在未过 TTL 的副本，且本地已落实该素材的失效水位。
      // 失效边界在对账时先推进水位再删旧条目，因此“水位已落实 + 新鲜条目”
      // 天然排除了越过边界的旧副本；发布器闸门还会用全局水位再复核一次。
      const entry = this.cache.hasFreshEntry(item.assetId, item.ttlSeconds, now);
      const isReady = Boolean(entry);
      if (!isReady) ready = false;
      return {
        assetId: item.assetId,
        ttlSeconds: item.ttlSeconds,
        ready: isReady,
        fetchedAt: entry?.fetchedAt ?? null,
        ageMs: entry ? now - entry.fetchedAt : null,
        revision: entry?.revision ?? null,
      };
    });
    // 本地失效水位是否已追平发布器告知的全局水位。
    // 重启后首个心跳尚无清单（preheatWatermarks 为空）时不报落后：发布器闸门会用全局水位兜底复核。
    const hasManifest = Object.keys(this.preheatWatermarks).length > 0;
    const watermarksAhead =
      !hasManifest ||
      job.items.every(
        (item) =>
          this.cache.invalidationWatermark(item.assetId) >= (this.preheatWatermarks[item.assetId] ?? 0),
      );
    return {
      configVersion: job.configVersion,
      ready,
      running: this.preheatRunning,
      watermarksAhead,
      items,
    };
  }

  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const pathname = url.pathname;
    if (pathname.startsWith('/__proxy/')) {
      await this.handleAdmin(pathname, url, res);
      return;
    }

    const started = Date.now();
    const cfg = this.config; // ★ 接入时的生效配置快照
    const route = matchRoute(cfg.routes, pathname);

    if (!route) {
      this.stats.noRoute += 1;
      this.appendRead({
        at: new Date().toISOString(),
        path: pathname,
        assetId: null,
        cache: 'NO_ROUTE',
        revision: null,
        ageMs: 0,
        durationMs: Date.now() - started,
        configVersion: cfg.configVersion,
      });
      res.writeHead(404, {
        'content-type': 'application/json; charset=utf-8',
        'x-proxy-id': this.opts.proxyId,
        'x-cache-status': 'NONE',
        'x-config-version': cfg.configVersion,
      });
      res.end(JSON.stringify({ error: `no route for ${pathname}`, configVersion: cfg.configVersion }));
      return;
    }

    try {
      const read = await this.readAsset(route);
      if (read.cache === 'HIT') this.stats.hits += 1;
      else if (read.cache === 'MISS') this.stats.misses += 1;
      else this.stats.stale += 1;

      const durationMs = Date.now() - started;
      this.appendRead({
        at: new Date().toISOString(),
        path: pathname,
        assetId: read.assetId,
        cache: read.cache,
        revision: read.revision,
        ageMs: Math.round(read.ageMs),
        durationMs,
        configVersion: cfg.configVersion,
      });
      console.log(
        `[proxy ${this.opts.proxyId}] ${req.method ?? 'GET'} ${pathname} -> ${read.cache} asset=${read.assetId} rev=${read.revision} age=${Math.round(read.ageMs)}ms ${durationMs}ms cfg=${cfg.configVersion}`,
      );
      res.writeHead(200, {
        'content-type': read.contentType || 'application/octet-stream',
        'x-proxy-id': this.opts.proxyId,
        'x-cache-status': read.cache,
        'x-cache-asset': read.assetId,
        'x-cache-revision': String(read.revision),
        'x-cache-age-seconds': (read.ageMs / 1000).toFixed(3),
        'x-config-version': cfg.configVersion,
        'cache-control': `public, max-age=${route.ttlSeconds}`,
      });
      res.end(read.body);
    } catch (err) {
      this.stats.errors += 1;
      const durationMs = Date.now() - started;
      this.appendRead({
        at: new Date().toISOString(),
        path: pathname,
        assetId: route.assetId,
        cache: 'ERROR',
        revision: null,
        ageMs: 0,
        durationMs,
        configVersion: cfg.configVersion,
      });
      console.error(`[proxy ${this.opts.proxyId}] ${pathname} 回源失败:`, (err as Error).message);
      res.writeHead(502, {
        'content-type': 'application/json; charset=utf-8',
        'x-proxy-id': this.opts.proxyId,
        'x-cache-status': 'ERROR',
        'x-config-version': cfg.configVersion,
      });
      res.end(JSON.stringify({ error: `origin fetch failed: ${(err as Error).message}` }));
    }
  }

  /** 缓存读取 + TTL 判定 + 回源（单飞）+ 过期降级。 */
  private async readAsset(route: RouteSpec): Promise<AssetRead> {
    const entry = this.cache.getEntry(route.assetId);
    const ttlMs = route.ttlSeconds * 1000;

    if (entry) {
      const ageMs = Date.now() - entry.fetchedAt;
      if (ageMs <= ttlMs) {
        const body = this.cache.readBody(route.assetId);
        if (body) {
          return {
            cache: 'HIT',
            assetId: entry.assetId,
            revision: entry.revision,
            contentType: entry.contentType,
            body,
            fetchedAt: entry.fetchedAt,
            ageMs,
          };
        }
      }
    }

    // 缺失或过期：回源。同素材并发请求合并为一次回源。
    const key = route.assetId;
    let job = this.inFlight.get(key);
    if (!job) {
      job = this.fetchFromOrigin(key);
      this.inFlight.set(key, job);
      job.finally(() => this.inFlight.delete(key)).catch(() => undefined);
    }

    try {
      const fresh = await job;
      return { cache: 'MISS', ...fresh, ageMs: 0 };
    } catch (err) {
      // 回源失败时，若磁盘上还有旧副本（即使已过 TTL），降级提供 STALE。
      if (entry) {
        const body = this.cache.readBody(route.assetId);
        if (body) {
          return {
            cache: 'STALE',
            assetId: entry.assetId,
            revision: entry.revision,
            contentType: entry.contentType,
            body,
            fetchedAt: entry.fetchedAt,
            ageMs: Date.now() - entry.fetchedAt,
          };
        }
      }
      throw err;
    }
  }

  private async fetchFromOrigin(assetId: string): Promise<OriginResult> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 15_000);
    try {
      const res = await fetch(`${this.opts.upstreamUrl}/assets/${encodeURIComponent(assetId)}`, {
        signal: controller.signal,
      });
      if (!res.ok) throw new Error(`upstream ${assetId} responded HTTP ${res.status}`);
      const body = Buffer.from(await res.arrayBuffer());
      const revision = Number(res.headers.get('x-asset-revision') ?? '0') || 0;
      const contentType = res.headers.get('content-type') ?? 'application/octet-stream';
      const stored = await this.cache.put({ assetId, revision, contentType, body });
      return {
        assetId: stored.assetId,
        revision: stored.revision,
        contentType: stored.contentType,
        body,
        fetchedAt: stored.fetchedAt,
      };
    } finally {
      clearTimeout(timer);
    }
  }

  private appendRead(record: ReadRecord): void {
    this.reads.push(record);
    if (this.reads.length > READ_RING_MAX) this.reads.splice(0, this.reads.length - READ_RING_MAX);
  }

  private async handleAdmin(pathname: string, url: URL, res: ServerResponse): Promise<void> {
    const json = (status: number, value: unknown): void => {
      res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(value, null, 2));
    };
    if (pathname === '/__proxy/healthz') {
      json(200, { ok: true, role: 'material-proxy', proxyId: this.opts.proxyId, configVersion: this.config.configVersion });
      return;
    }
    if (pathname === '/__proxy/status') {
      json(200, this.getStatus());
      return;
    }
    if (pathname === '/__proxy/reads') {
      const limit = Math.min(Number(url.searchParams.get('limit') ?? '200') || 200, READ_RING_MAX);
      json(200, { proxyId: this.opts.proxyId, reads: this.getReads(limit) });
      return;
    }
    json(404, { error: `unknown proxy admin route: ${pathname}` });
  }
}
