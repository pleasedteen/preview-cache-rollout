import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  AppliedConfig,
  HeartbeatRequest,
  HeartbeatResponse,
  ReadLedgerAck,
  ReadLedgerBatch,
  ProxyStats,
  ReadRecord,
  RouteSpec,
} from '../shared/types.ts';
import { httpJson, matchRoute, readJsonFile, sleep, writeJsonAtomic } from '../shared/util.ts';
import { CacheStore } from './cache.ts';
import { LedgerSpool } from './ledger-spool.ts';

export interface ProxyRuntimeOptions {
  proxyId: string;
  port: number;
  publisherUrl: string;
  upstreamUrl: string;
  cacheDir: string;
  pollMs: number;
  applyDelayMs: number;
  /** 台账未确认记录的重传轮询间隔（默认 250ms）。 */
  ledgerRetryMs?: number;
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
/** 台账明细在请求完成后多久合并触发一次上报（合并突发流量）。 */
const LEDGER_KICK_DELAY_MS = 70;
/** 无事件时的兜底重传轮询：仅当 spool 尚有未确认记录才发 HTTP。 */
const LEDGER_RETRY_MS_DEFAULT = 250;

/**
 * 代理运行时：
 * - config 是不可变整体替换的引用；每个请求在接入时取一次快照，
 *   之后路由/TTL 都用该快照，配置切换绝不等待在途回源；
 * - 缓存按素材共享，TTL 由接入时的路由规则计算；
 * - 失效 epoch 水位在对账时推进并清除旧条目，构成跨重启的失效边界；
 * - 所有读取都记录 HIT/MISS/STALE 并通过响应头与 /__proxy/reads 暴露；
 * - 每条读取同时写入持久化未确认台账 spool（磁盘最近 300 条 + 溢出 gap），
 *   由台账上传循环按稳定 id 幂等补报到发布器；发布器停机时继续服务、恢复后补报。
 */
export class ProxyRuntime {
  readonly configFile: string;
  config: AppliedConfig;
  /** 实际监听端口；--port 0 时由 main 在 listen 后回填。 */
  port: number;
  readonly cache: CacheStore;
  /** 持久化的未确认读取台账 spool（磁盘最近 300 条 + 溢出 gap）。 */
  readonly ledgerSpool: LedgerSpool;
  readonly stats: ProxyStats = { hits: 0, misses: 0, stale: 0, errors: 0, noRoute: 0 };
  private readonly reads: ReadRecord[] = [];
  private readonly startedAt = Date.now();
  private readonly inFlight = new Map<string, Promise<OriginResult>>();
  private loopTimer: ReturnType<typeof setTimeout> | null = null;
  private ledgerLoopTimer: ReturnType<typeof setTimeout> | null = null;
  private ledgerKickTimer: ReturnType<typeof setTimeout> | null = null;
  private ledgerUploading = false;
  private ledgerBatchesSent = 0;
  private ledgerFailures = 0;
  private ledgerLastUploadAt = 0;
  private ledgerLastError: string | null = null;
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
    this.ledgerSpool = new LedgerSpool(opts.cacheDir, opts.proxyId);
    const loaded = readJsonFile<AppliedConfig>(this.configFile);
    this.config = loaded && typeof loaded.configVersion === 'string' && Array.isArray(loaded.routes)
      ? loaded
      : { configVersion: 'empty', routes: [] };
  }

  /** 启动对账一次（先落实失效边界/命令），再开启周期对账与台账补报循环。 */
  async start(): Promise<void> {
    await this.syncOnce();
    this.scheduleNext(50);
    // 重启后 spool 里可能尚存未确认记录：尽快补报（发布器不可达时循环重试）。
    this.scheduleLedgerLoop(100);
  }

  stop(): void {
    this.stopped = true;
    if (this.loopTimer) clearTimeout(this.loopTimer);
    if (this.ledgerLoopTimer) clearTimeout(this.ledgerLoopTimer);
    if (this.ledgerKickTimer) clearTimeout(this.ledgerKickTimer);
  }

  /** 优雅退出前把 spool 的防抖落盘写完，保证重启后尚存记录不丢。 */
  async flushLedger(): Promise<void> {
    await this.ledgerSpool.flush().catch(() => undefined);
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
      ledger: {
        ...this.ledgerSpool.status(),
        uploading: this.ledgerUploading,
        batchesSent: this.ledgerBatchesSent,
        uploadFailures: this.ledgerFailures,
        lastUploadAt: this.ledgerLastUploadAt,
        lastUploadAgoMs: this.ledgerLastUploadAt ? Date.now() - this.ledgerLastUploadAt : null,
        lastError: this.ledgerLastError,
        /** pending=0 且无 gap 即确认追平；此时没有新请求就不会再发明细 HTTP。 */
        state: this.ledgerSpool.status().pending === 0 && this.ledgerSpool.status().gaps === 0
          ? 'caught-up'
          : 'pending',
      },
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

  /** 新台账记录产生后防抖触发一次上报（合并同一突发内的多条记录）。 */
  private kickLedgerUpload(): void {
    if (this.stopped) return;
    if (this.ledgerKickTimer) clearTimeout(this.ledgerKickTimer);
    this.ledgerKickTimer = setTimeout(() => {
      this.ledgerKickTimer = null;
      void this.uploadLedger();
    }, LEDGER_KICK_DELAY_MS);
    this.ledgerKickTimer.unref?.();
  }

  private scheduleLedgerLoop(delayMs?: number): void {
    if (this.stopped) return;
    const retryMs = this.opts.ledgerRetryMs ?? LEDGER_RETRY_MS_DEFAULT;
    this.ledgerLoopTimer = setTimeout(() => {
      void this.uploadLedger().finally(() => this.scheduleLedgerLoop(retryMs));
    }, delayMs ?? retryMs);
    this.ledgerLoopTimer.unref?.();
  }

  /**
   * 把 spool 中全部未确认记录与溢出 gap 作为一个批次 POST 给发布器。
   * - 没有待传内容时直接返回，不产生任何明细 HTTP（追平且无新请求即静默）；
   * - 只有收到 200 才按本次发出的 id 清除 spool；网络错误/回执丢失时整体保留，
   *   下一轮重传，发布器按稳定 id 幂等去重。
   */
  private async uploadLedger(): Promise<void> {
    if (this.ledgerUploading || this.stopped) return;
    const batch = this.ledgerSpool.snapshot();
    if (batch.records.length === 0 && batch.gaps.length === 0) return;

    this.ledgerUploading = true;
    try {
      const payload: ReadLedgerBatch = {
        proxyId: this.opts.proxyId,
        records: batch.records,
        gaps: batch.gaps,
        sentAt: Date.now(),
      };
      const { status, data } = await httpJson<ReadLedgerAck>(
        'POST',
        `${this.opts.publisherUrl}/control/reads`,
        payload,
        5_000,
      );
      if (status !== 200) throw new Error(`publisher reads HTTP ${status}`);
      const ack = data as ReadLedgerAck;
      // 服务端已整批持久化（重复 id 也已识别）；仅确认本次发出的内容。
      this.ledgerSpool.acknowledgeSent(batch.records, batch.gaps);
      this.ledgerBatchesSent += 1;
      this.ledgerLastUploadAt = Date.now();
      this.ledgerLastError = null;
      if (ack.duplicates > 0) {
        console.log(
          `[proxy ${this.opts.proxyId}] 台账重传批次 ${batch.records.length} 条，发布器去重 ${ack.duplicates} 条`,
        );
      }
    } catch (err) {
      // 发布器不可达 / 回执丢失：记录留在磁盘 spool，代理继续接请求，稍后补报。
      this.ledgerLastError = (err as Error).message;
      this.ledgerFailures += 1;
    } finally {
      this.ledgerUploading = false;
    }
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

      const purged = this.cache.applyInvalidations(resp.invalidations ?? []);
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
        targetVersion: cfg.targetVersion,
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
        targetVersion: cfg.targetVersion,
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
        targetVersion: cfg.targetVersion,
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
    // 同一份读取事实进入持久化未确认 spool，并触发向发布器的台账上报。
    this.ledgerSpool.append(record);
    this.kickLedgerUpload();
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
    if (pathname === '/__proxy/ledger') {
      // 持久化未确认 spool 的观测视图（含待传记录序号与溢出 gap）。
      const snap = this.ledgerSpool.snapshot();
      json(200, {
        proxyId: this.opts.proxyId,
        status: this.getStatus().ledger,
        pendingRecords: snap.records.map((r) => ({
          id: r.id, seq: r.seq, path: r.path, cache: r.cache,
          assetId: r.assetId, revision: r.revision, configVersion: r.configVersion,
          targetVersion: r.targetVersion ?? null, atMs: r.atMs,
        })),
        gaps: snap.gaps,
      });
      return;
    }
    json(404, { error: `unknown proxy admin route: ${pathname}` });
  }
}
