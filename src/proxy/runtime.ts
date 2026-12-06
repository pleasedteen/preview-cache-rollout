import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  AppliedConfig,
  HeartbeatRequest,
  HeartbeatResponse,
  InvalidationRecord,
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

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk as Buffer);
  const raw = Buffer.concat(chunks).toString('utf8');
  if (!raw.trim()) return {};
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    throw new Error('请求体不是合法 JSON');
  }
}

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

  /** 接收发布器推送的失效边界（不等下一轮轮询，立即生效并落盘）。 */
  async applyPushedInvalidations(records: InvalidationRecord[]): Promise<string[]> {
    const purged = await this.cache.applyInvalidations(records);
    if (purged.length > 0) {
      console.log(`[proxy ${this.opts.proxyId}] 失效边界（推送）生效，清除缓存素材: ${purged.join(', ')}`);
    }
    return purged;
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

      const purged = await this.cache.applyInvalidations(resp.invalidations ?? []);
      if (purged.length > 0) {
        console.log(`[proxy ${this.opts.proxyId}] 失效边界生效，清除缓存素材: ${purged.join(', ')}`);
      }

      const cmd = resp.command;
      if ((cmd.kind === 'apply' || cmd.kind === 'rollback') && cmd.config.configVersion !== this.config.configVersion) {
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
        this.lastCommand = `${cmd.kind}:${next.configVersion}`;
        console.log(
          `[proxy ${this.opts.proxyId}] 配置生效 ${next.configVersion} target=${next.targetVersion ?? '-'} routes=${next.routes.length}`,
        );
      }
    } catch (err) {
      this.lastSyncError = (err as Error).message;
      // 发布器不可达时不影响接请求：继续使用内存/磁盘上的当前配置与缓存。
    } finally {
      this.syncing = false;
    }
  }

  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const pathname = url.pathname;
    if (pathname.startsWith('/__proxy/')) {
      await this.handleAdmin(pathname, url, req, res);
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
    // ★ 接入时捕获失效水位：此后该请求的回源都绑定这个 epoch。
    //   失效边界一旦推进，新请求会用更高的 epoch 另起回源，绝不共用旧回源。
    const epoch = this.cache.invalidationWatermark(route.assetId);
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

    // 缺失或过期：回源。同素材、同一失效边界内的并发请求合并为一次回源。
    const key = `${route.assetId}@${epoch}`;
    let job = this.inFlight.get(key);
    if (!job) {
      job = this.fetchFromOrigin(route.assetId, epoch);
      this.inFlight.set(key, job);
      job
        .finally(() => {
          if (this.inFlight.get(key) === job) this.inFlight.delete(key);
        })
        .catch(() => undefined);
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

  private async fetchFromOrigin(assetId: string, epoch: number): Promise<OriginResult> {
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
      // 缓存写入带 epoch 栅栏：回源期间若确认了新失效边界，结果不落盘（返回 null）。
      const stored = await this.cache.put({ assetId, revision, contentType, body, epoch });
      return {
        assetId: stored?.assetId ?? assetId,
        revision: stored?.revision ?? revision,
        contentType: stored?.contentType ?? contentType,
        body,
        fetchedAt: stored?.fetchedAt ?? Date.now(),
      };
    } finally {
      clearTimeout(timer);
    }
  }

  private appendRead(record: ReadRecord): void {
    this.reads.push(record);
    if (this.reads.length > READ_RING_MAX) this.reads.splice(0, this.reads.length - READ_RING_MAX);
  }

  private async handleAdmin(pathname: string, url: URL, req: IncomingMessage, res: ServerResponse): Promise<void> {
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
    if (pathname === '/__proxy/invalidations' && req.method === 'POST') {
      // 发布器确认失效后立即推送：在线代理无需等待下一轮轮询即可删除旧副本。
      const body = await readJsonBody(req);
      const records = Array.isArray(body) ? body : (body as { invalidations?: unknown }).invalidations;
      if (!Array.isArray(records)) {
        json(400, { error: 'expected invalidation records array' });
        return;
      }
      const purged = await this.applyPushedInvalidations(records as InvalidationRecord[]);
      json(200, { ok: true, purged });
      return;
    }
    json(404, { error: `unknown proxy admin route: ${pathname}` });
  }
}
