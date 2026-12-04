import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  AppliedConfig,
  HeartbeatRequest,
  HeartbeatResponse,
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
  readonly stats: ProxyStats = { hits: 0, misses: 0, stale: 0, errors: 0, noRoute: 0, gated: 0 };
  private readonly reads: ReadRecord[] = [];
  private readonly startedAt = Date.now();
  private readonly inFlight = new Map<string, Promise<OriginResult>>();
  private loopTimer: ReturnType<typeof setTimeout> | null = null;
  private syncing = false;
  private stopped = false;
  private lastSyncAt = 0;
  private lastSyncError: string | null = null;
  private lastCommand: string | null = null;
  /**
   * 启动闸门：首次与发布器成功对账、且失效补账全部完成（无 hasMore 遗留）
   * 之前为 false。闸门未开时业务请求一律 503，绝不命中尚未核实的磁盘旧缓存——
   * 包括排在后续补账轮次里、边界尚未落实到的素材条目。
   * 一旦开过，后续发布器短暂不可用不影响接流量（内存配置/水位已是核实过的）。
   */
  private primed = false;
  /** 最近一次心跳发布器告知是否仍有失效批次待补。 */
  private catchUpPending = false;
  /** 累计下发的失效记录条数与补账轮次（观测用，稳态应停止增长）。 */
  private invalidationsReceived = 0;
  private catchUpRounds = 0;
  private readonly opts: ProxyRuntimeOptions;

  constructor(opts: ProxyRuntimeOptions) {
    this.opts = opts;
    mkdirSync(opts.cacheDir, { recursive: true });
    this.port = opts.port;
    this.configFile = join(opts.cacheDir, 'applied-config.json');
    this.cache = new CacheStore(opts.cacheDir);
    const loaded = readJsonFile<AppliedConfig>(this.configFile);
    this.config = loaded && typeof loaded.configVersion === 'string' && Array.isArray(loaded.routes)
      ? loaded
      : { configVersion: 'empty', routes: [] };
  }

  /** 启动对账一次（先落实失效边界/命令），再开启周期对账。 */
  async start(): Promise<void> {
    await this.syncOnce();
    this.scheduleNext(50);
  }

  stop(): void {
    this.stopped = true;
    if (this.loopTimer) clearTimeout(this.loopTimer);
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
      primed: this.primed,
      catchUpPending: this.catchUpPending,
      invalidationAck: this.cache.maxInvalidationAck(),
      invalidationsReceived: this.invalidationsReceived,
      catchUpRounds: this.catchUpRounds,
      lastSyncAt: this.lastSyncAt,
      lastSyncAgoMs: this.lastSyncAt ? Date.now() - this.lastSyncAt : null,
      lastSyncError: this.lastSyncError,
      lastCommand: this.lastCommand,
      invalidations: this.cache.invalidationMap(),
      cacheEntries: this.cache.report().entries,
      stats: { ...this.stats },
      readsCount: this.reads.length,
    };
  }

  /** 启动闸门是否已打开（首次成功对账并落实失效边界）。 */
  isPrimed(): boolean {
    return this.primed;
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

  /**
   * 与发布器对账：上报实际配置/缓存与已落实的失效游标，接收命令与一个失效批次。
   *
   * 失效补账协议（有界、可续）：
   * - 心跳只携带一个数字游标 invalidationAck（各素材已落盘水位的最大值），
   *   追平且无新失效时响应里的失效数组为空，双向数据量都不随历史增长；
   * - 每轮最多收到 64 条，且每个漏掉失效的素材只有截至轮开始的最后一次失效；
   * - 收到的批次先推进内存水位、清缓存，再 await 落盘；落盘成功后下一次心跳
   *   才上报新游标，因此发布器/代理重启都从已确认进度续补，进度绝不回退。
   */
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
        invalidationAck: this.cache.maxInvalidationAck(),
      };
      const { status, data } = await httpJson<HeartbeatResponse>(
        'POST',
        `${this.opts.publisherUrl}/control/heartbeat`,
        hb,
        5_000,
      );
      if (status !== 200) throw new Error(`publisher heartbeat HTTP ${status}`);
      const resp = data as HeartbeatResponse;
      const batch = resp.invalidations ?? [];

      // 先在内存推进水位/清缓存，再 await 落盘。await 期间事件循环可处理其他请求，
      // 因此落盘之后的所有状态提交（计数/闸门/catchUpPending）必须放在同一同步块，
      // 避免 /__proxy/status 读到“水位已推进、轮次计数仍旧”的中间态。
      const purged = batch.length > 0 ? this.cache.applyInvalidations(batch) : [];
      if (batch.length > 0) await this.cache.flush();

      // ---- 以下为无 await 同步提交块：本轮对账结果一次性可见 ----
      this.lastSyncAt = Date.now();
      this.lastSyncError = null;
      if (batch.length > 0) {
        this.invalidationsReceived += batch.length;
        this.catchUpRounds += 1;
        if (purged.length > 0) {
          console.log(`[proxy ${this.opts.proxyId}] 失效边界生效，清除缓存素材: ${purged.join(', ')}`);
        }
      }
      this.catchUpPending = resp.hasMoreInvalidations === true;

      const cmd = resp.command;
      if ((cmd.kind === 'apply' || cmd.kind === 'rollback') && cmd.config.configVersion !== this.config.configVersion) {
        // 启用延迟必须在同步提交块之外 await；配置切换本身仍是一次原子引用替换。
        if (this.opts.applyDelayMs > 0) await sleep(this.opts.applyDelayMs);
        const next: AppliedConfig = {
          configVersion: cmd.config.configVersion,
          routes: cmd.config.routes.map((r) => ({ ...r })),
          releaseId: cmd.config.releaseId,
          targetVersion: cmd.config.targetVersion,
        };
        this.config = next;
        await writeJsonAtomic(this.configFile, next);
        this.lastCommand = `${cmd.kind}:${next.configVersion}`;
        console.log(
          `[proxy ${this.opts.proxyId}] 配置生效 ${next.configVersion} target=${next.targetVersion ?? '-'} routes=${next.routes.length}`,
        );
      }

      // 首次成功对账（失效批次已落实落盘、命令已处理），且发布器确认没有更多
      // 失效批次后，才打开启动闸门：补账未完成期间任何磁盘旧缓存都尚未核实，不得命中。
      if (!this.primed && !this.catchUpPending) {
        this.primed = true;
        console.log(`[proxy ${this.opts.proxyId}] 首次对账完成且失效补账已追平，启动闸门打开，开始接业务流量`);
      }
    } catch (err) {
      this.lastSyncError = (err as Error).message;
      // 发布器不可达时不影响已核实代理接请求：继续使用内存/磁盘上的当前配置与缓存。
      // 但启动闸门未开时（从未成功对账）业务请求仍被拒绝，不会命中未核实的旧缓存。
    } finally {
      this.syncing = false;
    }
  }

  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const pathname = url.pathname;
    if (pathname.startsWith('/__proxy/')) {
      await this.handleAdmin(pathname, url, res);
      return;
    }

    // 启动闸门：首次对账核实失效边界之前，不允许命中磁盘上的旧缓存（可能已被失效）。
    // 管理面端点仍可用，便于观测就绪状态；业务请求返回 503 并计入 stats.gated。
    if (!this.primed) {
      this.stats.gated += 1;
      res.writeHead(503, {
        'content-type': 'application/json; charset=utf-8',
        'x-proxy-id': this.opts.proxyId,
        'x-proxy-primed': 'false',
        'retry-after': '1',
      });
      res.end(JSON.stringify({
        error: 'proxy not primed: waiting for first publisher reconciliation before serving cache',
        proxyId: this.opts.proxyId,
      }));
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
      json(200, {
        ok: true,
        role: 'material-proxy',
        proxyId: this.opts.proxyId,
        configVersion: this.config.configVersion,
        primed: this.primed,
      });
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
