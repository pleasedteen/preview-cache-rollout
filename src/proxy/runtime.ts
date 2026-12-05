import { mkdirSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type {
  AppliedConfig,
  HeartbeatRequest,
  HeartbeatResponse,
  ProxyRole,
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

/** 校验磁盘上的配置快照是否可用（损坏/半截文件不能当作生效配置）。 */
function validConfig(value: AppliedConfig | null): value is AppliedConfig {
  return Boolean(
    value
    && typeof value === 'object'
    && typeof value.configVersion === 'string'
    && Array.isArray(value.routes),
  );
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
  /** 落盘的“最后采纳配置”副本：新实例即使缓存目录为空，也能在首个请求前恢复路由与 TTL。 */
  readonly inheritedConfigFile: string;
  config: AppliedConfig;
  /** 本进程实例的唯一标识：发布器用它区分同一 id 的前后任实例。 */
  readonly instanceId: string = randomUUID();
  readonly instanceStartedAt: number = Date.now();
  /** active 角色：同一 proxyId 只有 active 实例接业务请求，其他实例待命。 */
  role: ProxyRole = 'active';
  /** 最近一次获得的租约代数（old 实例被顶替后冻结在这里）。 */
  leaseGeneration = 0;
  /** 实际监听端口；--port 0 时由 main 在 listen 后回填。 */
  port: number;
  /** 实际服务地址；listen 后回填，用于心报告与在任实例存活探测。 */
  baseUrl = '';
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
  /** 启动阶段是否已完成一次对账（决定是否可以在首个请求前恢复配置）。 */
  private syncedOnce = false;
  private readonly opts: ProxyRuntimeOptions;

  constructor(opts: ProxyRuntimeOptions) {
    this.opts = opts;
    mkdirSync(opts.cacheDir, { recursive: true });
    this.port = opts.port;
    this.configFile = join(opts.cacheDir, 'applied-config.json');
    this.inheritedConfigFile = join(opts.cacheDir, 'inherited-config.json');
    this.cache = new CacheStore(opts.cacheDir);

    // 1) 本进程自己上次落盘的生效配置（同缓存目录重启：配置与缓存一起续用）。
    const own = readJsonFile<AppliedConfig>(this.configFile);
    // 2) 同一 proxyId 的“最后采纳配置”副本：即使换端口/换缓存目录，空缓存代理也能在这里找到它。
    const inherited = readJsonFile<AppliedConfig>(this.inheritedConfigFile);
    this.config = validConfig(own) ? own! : validConfig(inherited) ? inherited! : { configVersion: 'empty', routes: [] };
    if (!validConfig(own) && validConfig(inherited)) {
      console.log(
        `[proxy ${opts.proxyId}] 未找到本目录生效配置，继承该代理最后采纳配置 ${inherited!.configVersion}（无需等待发布器）`,
      );
    }
  }

  /**
   * 启动对账一次（先落实失效边界/命令、确定 active 角色），再开启周期对账。
   *
   * 接班语义：如果本实例尚未接住任何请求、且发布器采纳的“最后配置”比本地新，
   * 就在监听端口之前直接恢复它（路由和 TTL 一并恢复），因此接班代理的首个请求
   * 就按发布器最后一次采纳的配置处理，哪怕那批发布还没完成。
   */
  async start(): Promise<void> {
    await this.syncOnce(false);
    // 发布器在线时，先在监听端口之前确定角色：
    // 若本实例是继任者（旧实例已退出），尽快拿到 active 再开始接流量，
    // 避免“端口已监听、首个请求却被 standby 拒绝”的窗口。
    // 若确实还有在任实例，或发布器不可达，则最多等一小段就照常监听（standby/本地配置待命）。
    // 发布器会在下一次心跳时（或探测确认旧实例不可达后）把本实例升为 active。
    // 这里最多等 2s：若在任实例确实仍健康，就仍以 standby 监听并继续轮询。
    // 启动阶段只做“确定角色 + 恢复最后采纳配置 + 落实失效边界”，
    // 不在这里等待切换命令的启用延迟：先按恢复的配置开始接流量，
    // 待生效的切换由监听后的下一次对账在后台完成（符合“首个请求按最后采纳配置处理”）。
    const deadline = Date.now() + 2_000;
    while (this.role !== 'active' && this.lastSyncError === null && Date.now() < deadline) {
      await sleep(40);
      await this.syncOnce(false);
    }
    this.syncedOnce = true;
    this.scheduleNext(50);
  }

  /** 监听端口后把实际端口补报一次，让发布器尽快看到新实例。 */
  async announce(): Promise<void> {
    await this.syncOnce();
  }

  stop(): void {
    this.stopped = true;
    if (this.loopTimer) clearTimeout(this.loopTimer);
  }

  /** 发布器不可达时的接班兜底：从本地“最后采纳配置”副本恢复（空缓存也不影响首个请求）。 */
  private recoverLocalFallback(): void {
    const inherited = readJsonFile<AppliedConfig>(this.inheritedConfigFile);
    if (!validConfig(inherited)) return;
    if (this.config.configVersion === inherited.configVersion) return;
    const next: AppliedConfig = {
      configVersion: inherited.configVersion,
      routes: inherited.routes.map((r) => ({ ...r })),
      releaseId: inherited.releaseId,
      targetVersion: inherited.targetVersion,
    };
    this.config = next;
    this.lastCommand = `inherit-local:${next.configVersion}`;
    void writeJsonAtomic(this.configFile, next).catch(() => undefined);
    console.log(`[proxy ${this.opts.proxyId}] 发布器不可达，按本地最后采纳配置接班 ${next.configVersion}`);
  }

  getStatus(): Record<string, unknown> {
    return {
      proxyId: this.opts.proxyId,
      instanceId: this.instanceId,
      instanceStartedAt: this.instanceStartedAt,
      role: this.role,
      leaseGeneration: this.leaseGeneration,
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

  getReads(limit: number): ReadRecord[] {
    return this.reads.slice(-limit).reverse();
  }

  private scheduleNext(delayMs?: number): void {
    if (this.stopped) return;
    this.loopTimer = setTimeout(() => {
      void this.syncOnce().finally(() => this.scheduleNext());
    }, delayMs ?? this.opts.pollMs);
  }

  /** 与发布器对账：上报实际配置/缓存，接收角色/命令与失效记录。 */
  async syncOnce(applyCommands = true): Promise<void> {
    if (this.syncing || this.stopped) return;
    this.syncing = true;
    try {
      const hb: HeartbeatRequest = {
        proxyId: this.opts.proxyId,
        instanceId: this.instanceId,
        instanceStartedAt: this.instanceStartedAt,
        leaseGeneration: this.leaseGeneration,
        pollMs: this.opts.pollMs,
        applyDelayMs: this.opts.applyDelayMs,
        pid: process.pid,
        port: this.port,
        baseUrl: this.baseUrl || `http://127.0.0.1:${this.port}`,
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

      // 失效边界对 active/待命实例都生效：旧副本绝不跨边界复用。
      const purged = this.cache.applyInvalidations(resp.invalidations ?? []);
      if (purged.length > 0) {
        console.log(`[proxy ${this.opts.proxyId}] 失效边界生效，清除缓存素材: ${purged.join(', ')}`);
      }

      // 角色/租约：被继任者顶替的实例冻结在旧代数上，不再接收切换命令、也不得覆盖新实例。
      const role: ProxyRole = resp.isActive === false || resp.role === 'standby' ? 'standby' : 'active';
      const fenced = Boolean(resp.fenced) || role !== 'active';
      const becameActive = this.role !== 'active' && role === 'active';
      if (role !== this.role) {
        this.role = role;
        console.log(
          `[proxy ${this.opts.proxyId}] ${role === 'active' ? '成为 active 实例' : '转为 standby（被同 ID 继任实例顶替）'} `
          + `gen=${resp.leaseGeneration ?? this.leaseGeneration} instance=${this.instanceId.slice(0, 8)}`,
        );
      }
      if (resp.leaseGeneration !== undefined) this.leaseGeneration = resp.leaseGeneration;

      if (fenced) {
        this.lastCommand = 'fenced';
        return; // 待命实例不对本地配置做任何采纳/切换。
      }

      // “最后采纳配置”：发布器记录的权威副本。它可能来自刚退出的前任实例。
      // 本地尚未接住请求（启动阶段 / 空缓存接班 / 重新拿回 active）时直接恢复它（路由与 TTL 一并恢复）。
      const adopted = resp.lastAcceptedConfig;
      if (adopted && typeof adopted.configVersion === 'string' && Array.isArray(adopted.routes)) {
        const shouldRecover = becameActive
          || !this.syncedOnce
          || this.config.configVersion === 'empty'
          || (this.config.configVersion !== adopted.configVersion && this.reads.length === 0);
        if (shouldRecover && adopted.configVersion !== this.config.configVersion) {
          await this.applyConfig(adopted, 'inherit');
        }
      }

      const cmd = resp.command;
      if (applyCommands
        && (cmd.kind === 'apply' || cmd.kind === 'rollback')
        && cmd.config.configVersion !== this.config.configVersion) {
        await this.applyConfig(cmd.config, cmd.kind);
      }
    } catch (err) {
      this.lastSyncError = (err as Error).message;
      // 发布器不可达时不影响接请求：继续使用内存/磁盘上的当前配置与缓存。
      // 在任实例在发布器停机期间继续按当前配置服务；待命实例也保持自己的配置待命。
      // 若本实例是全新启动（尚未接住任何请求）且本地有“最后采纳配置”副本，则按它接班。
      if (!this.syncedOnce && this.reads.length === 0) this.recoverLocalFallback();
    } finally {
      this.syncing = false;
    }
  }

  /** 原子切换配置并落盘：所有等待者都在赋值那一刻看到完整的新配置。 */
  private async applyConfig(raw: AppliedConfig, kind: string): Promise<void> {
    // 模拟代理侧启用延迟：延迟期间旧配置仍在服务，切换在赋值那一刻原子生效。
    if (this.opts.applyDelayMs > 0 && kind !== 'inherit') await sleep(this.opts.applyDelayMs);
    const next: AppliedConfig = {
      configVersion: raw.configVersion,
      routes: Array.isArray(raw.routes) ? raw.routes.map((r) => ({ ...r })) : [],
      releaseId: raw.releaseId,
      targetVersion: raw.targetVersion,
    };
    this.config = next;
    this.lastCommand = `${kind}:${next.configVersion}`;
    // 落盘两份：本目录的生效配置 + 该代理最后采纳配置（供换端口/空缓存的新实例接班）。
    await Promise.all([
      writeJsonAtomic(this.configFile, next).catch((err) => {
        this.lastSyncError = `write applied-config failed: ${(err as Error).message}`;
      }),
      writeJsonAtomic(this.inheritedConfigFile, next).catch(() => undefined),
    ]);
    console.log(
      `[proxy ${this.opts.proxyId}] 配置生效 ${next.configVersion} target=${next.targetVersion ?? '-'} routes=${next.routes.length} (${kind})`,
    );
  }

  async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const pathname = url.pathname;
    if (pathname.startsWith('/__proxy/')) {
      await this.handleAdmin(pathname, url, res);
      return;
    }

    // 同一 proxyId 只允许一个 active 实例接素材请求：
    // 被继任者顶替的实例（standby）对业务请求直接拒绝，绝不与 active 实例串报版本/双写缓存。
    if (this.role !== 'active') {
      res.writeHead(503, {
        'content-type': 'application/json; charset=utf-8',
        'x-proxy-id': this.opts.proxyId,
        'x-proxy-role': 'standby',
        'x-cache-status': 'NONE',
        'x-config-version': this.config.configVersion,
        'retry-after': '1',
      });
      res.end(JSON.stringify({
        error: `proxy instance ${this.opts.proxyId} is standby (another instance is active)`,
        role: this.role,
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
        proxyRole: this.role,
        instanceId: this.instanceId,
        configVersion: this.config.configVersion,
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
