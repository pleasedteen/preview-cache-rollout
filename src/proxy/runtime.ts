import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  AppliedConfig,
  ControlCommand,
  HeartbeatRequest,
  HeartbeatResponse,
  ProxyStats,
  ReadRecord,
  RouteSpec,
} from '../shared/types.ts';
import { httpJson, matchRoute, readJsonFile, writeJsonAtomic } from '../shared/util.ts';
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

/** 一个已接收、正在等待启用延迟的配置切换；可被更新的命令撤销。 */
interface PendingEnable {
  version: string;
  timer: ReturnType<typeof setTimeout>;
  /** 每次撤销/取代都递增，使旧定时器回调即使触发也不会生效。 */
  token: number;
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
  /** 当前挂起的延迟启用（等待 applyDelayMs 后才原子替换 config）；null 表示无挂起切换。 */
  private pendingEnable: PendingEnable | null = null;
  private enableToken = 0;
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
    this.cancelPendingEnable();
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
      pendingEnable: this.pendingEnable?.version ?? null,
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
        pendingEnable: this.pendingEnable?.version ?? null,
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

      // 命令处理不再阻塞对账循环：延迟启用以可撤销定时器挂起，
      // 后续心跳照常进行，回退命令能在启用等待结束前到达并撤销切换。
      this.handleCommand(resp.command);
    } catch (err) {
      this.lastSyncError = (err as Error).message;
      // 发布器不可达时不影响接请求：继续使用内存/磁盘上的当前配置与缓存。
    } finally {
      this.syncing = false;
    }
  }

  /**
   * 处理一条幂等控制命令。
   * - 同一 configVersion 的重复下发不重置延迟计时（心跳周期重发是常态）；
   * - 不同目标的新命令会撤销尚未触发的延迟启用——回退在 apply 等待窗口内到达时，
   *   挂起的新版切换被直接取消，代理始终按当前基线配置服务；
   * - 延迟结束真正提交时才替换不可变配置引用并原子落盘；
   * - 命令本身不携带发布终态，防“迟到切换”靠“撤销挂起 + 发布器以实际上报与
   *   pendingEnable 为准收敛回退”双重保证。
   */
  private handleCommand(cmd: ControlCommand): void {
    if (cmd.kind === 'none') return;
    const target = cmd.config;

    if (this.pendingEnable && this.pendingEnable.version === target.configVersion) {
      // 同一目标的重复命令：保持既有启用计划（不 clearTimeout、不重新计时）。
      return;
    }

    // 新目标取代旧计划：撤销任何挂起的延迟启用。
    this.cancelPendingEnable();

    if (target.configVersion === this.config.configVersion) {
      // 目标就是当前生效配置（典型：撤销在途 apply 后，回退基线正是当前配置）。
      this.lastCommand = `${cmd.kind}:${target.configVersion}:baseline-current`;
      console.log(
        `[proxy ${this.opts.proxyId}] 收到 ${cmd.kind} 目标 ${target.configVersion}，与当前生效配置一致；`
        + '已撤销挂起切换，业务继续按当前基线处理',
      );
      return;
    }

    const token = ++this.enableToken;
    if (this.opts.applyDelayMs > 0) {
      const timer = setTimeout(() => {
        if (this.stopped) return;
        if (!this.pendingEnable || this.pendingEnable.token !== token) return;
        this.pendingEnable = null;
        void this.commitConfig(target);
      }, this.opts.applyDelayMs);
      timer.unref();
      this.pendingEnable = { version: target.configVersion, timer, token };
      this.lastCommand = `${cmd.kind}:${target.configVersion}:pending-${this.opts.applyDelayMs}ms`;
      console.log(
        `[proxy ${this.opts.proxyId}] 收到 ${cmd.kind} -> ${target.configVersion}，`
        + `${this.opts.applyDelayMs}ms 后启用（等待结束前可被更新命令撤销）`,
      );
    } else {
      void this.commitConfig(target);
    }
  }

  /** 撤销挂起的延迟启用并使旧令牌失效。 */
  private cancelPendingEnable(): void {
    if (this.pendingEnable) {
      clearTimeout(this.pendingEnable.timer);
      this.pendingEnable = null;
    }
    this.enableToken += 1;
  }

  /** 原子提交一份配置：先整体替换内存引用（新请求即刻接入），再落盘。 */
  private async commitConfig(target: AppliedConfig): Promise<void> {
    const next: AppliedConfig = {
      configVersion: target.configVersion,
      routes: target.routes.map((r) => ({ ...r })),
      releaseId: target.releaseId,
      targetVersion: target.targetVersion,
    };
    this.config = next;
    await writeJsonAtomic(this.configFile, next);
    this.lastCommand = `applied:${next.configVersion}`;
    console.log(
      `[proxy ${this.opts.proxyId}] 配置生效 ${next.configVersion} target=${next.targetVersion ?? '-'} routes=${next.routes.length}`,
    );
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
