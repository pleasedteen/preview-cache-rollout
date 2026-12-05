import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type {
  HeartbeatRequest,
  HeartbeatResponse,
  ProxyRegistryEntry,
  ReleaseSpec,
} from '../shared/types.ts';
import { ApiError, ReleaseEngine } from './engine.ts';
import { LeaseManager } from './leases.ts';
import type { PublisherStore } from './store.ts';

const ONLINE_WINDOW_MS = 1_500;

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buf = chunk as Buffer;
    size += buf.length;
    if (size > 2 * 1024 * 1024) throw new ApiError(413, '请求体过大');
    chunks.push(buf);
  }
  const raw = Buffer.concat(chunks).toString('utf8');
  if (!raw.trim()) return {};
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    throw new ApiError(400, '请求体不是合法 JSON');
  }
}

function sendJson(res: ServerResponse, status: number, value: unknown): void {
  const body = JSON.stringify(value, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
  });
  res.end(body);
}

/** 最近一次健康探测结果的小缓存，避免每次心跳都重复探测其他实例。 */
const probeCache = new Map<string, { at: number; alive: boolean }>();
const PROBE_CACHE_MS = 400;

async function instanceAlive(instanceId: string, baseUrl: string): Promise<boolean> {
  const cached = probeCache.get(instanceId);
  if (cached && Date.now() - cached.at < PROBE_CACHE_MS) return cached.alive;
  let alive = false;
  try {
    const res = await fetch(`${baseUrl}/__proxy/healthz`, { signal: AbortSignal.timeout(300) });
    if (res.ok) {
      const body = (await res.json()) as { ok?: boolean; instanceId?: string };
      alive = Boolean(body?.ok) && (body?.instanceId === undefined || body.instanceId === instanceId);
    }
  } catch {
    alive = false;
  }
  probeCache.set(instanceId, { at: Date.now(), alive });
  return alive;
}

/** 探测在任实例是否仍在服务（只在与当前 active 不同的实例上报时使用）。 */
async function probeActive(
  lease: { activeInstanceId: string | null; activeBaseUrl?: string } | undefined,
  hb: HeartbeatRequest,
): Promise<boolean | undefined> {
  if (!lease?.activeInstanceId || !lease.activeBaseUrl) return undefined;
  if (lease.activeInstanceId === (hb.instanceId ?? null)) return undefined; // 同一实例无需探测
  // 只有确实回应该 active 实例自己的健康检查才算“在任者仍活着”。
  return instanceAlive(lease.activeInstanceId, lease.activeBaseUrl);
}

/**
 * 检查当前批中“已 applied”的其他代理，其实际生效证据是否来自已经死掉的实例。
 * 一旦探测确认在任实例不可达，立即作废该证据，避免第二批被旧的 applied 提前放行。
 */
async function collectDeadEvidence(
  engine: ReleaseEngine,
  leases: LeaseManager,
  hb: HeartbeatRequest,
): Promise<string[]> {
  const dead: string[] = [];
  for (const rec of engine.list()) {
    if (rec.status !== 'running' && rec.status !== 'paused') continue;
    const ids = rec.batches[rec.currentBatch];
    if (!ids) continue;
    for (const pid of ids) {
      if (pid === hb.proxyId) continue;
      const ps = rec.proxies[pid];
      if (!ps || ps.phase !== 'applied') continue;
      const lease = leases.get(pid);
      if (!lease?.activeInstanceId || !lease.activeBaseUrl) continue;
      const alive = await instanceAlive(lease.activeInstanceId, lease.activeBaseUrl);
      if (!alive) dead.push(pid);
    }
  }
  return dead;
}

function publicProxy(entry: ProxyRegistryEntry, now: number): ProxyRegistryEntry & { online: boolean; lastSeenAgoMs: number } {
  return { ...entry, online: now - entry.lastSeen <= ONLINE_WINDOW_MS, lastSeenAgoMs: now - entry.lastSeen };
}

export interface PublisherServerHandle {
  server: Server;
  engine: ReleaseEngine;
  leases: LeaseManager;
  registry: Map<string, ProxyRegistryEntry>;
  start: (port: number) => Promise<Server>;
  stop: () => Promise<void>;
  /** 启动后校验持久化的代理租约（在任实例不可达就标记失效）。 */
  refreshLeases: () => Promise<void>;
}

export function createPublisherServer(store: PublisherStore): PublisherServerHandle {
  // 租约表与发布状态同一份持久化文件：发布器重启后仍能区分代理前后任。
  const leases = new LeaseManager(store.state, () => store.save());
  const engine = new ReleaseEngine(store.state, () => store.save(), leases);
  const registry = new Map<string, ProxyRegistryEntry>();
  const server = createServer((req, res) => {
    void handle(req, res).catch((err) => {
      const status = err instanceof ApiError ? err.status : 500;
      if (status >= 500) console.error('[publisher] handler error:', err);
      if (!res.headersSent) sendJson(res, status, { error: (err as Error).message ?? 'internal error' });
      else res.end();
    });
  });

  async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const p = url.pathname;
    const method = req.method ?? 'GET';

    if (p === '/healthz' && method === 'GET') {
      sendJson(res, 200, { ok: true, role: 'publisher', bootCount: store.state.bootCount });
      return;
    }

    // ---------- 代理控制面 ----------
    if (p === '/control/heartbeat' && method === 'POST') {
      const hb = (await readJsonBody(req)) as HeartbeatRequest;
      if (!hb.proxyId || !hb.applied) throw new ApiError(400, '心跳缺少 proxyId/applied');
      const now = Date.now();

      // 1) 先判定 active 角色：同一 proxyId 只允许一份接素材请求，旧实例不能覆盖新实例。
      // 若来者是另一个实例，先探测“在任实例是否还活着”：活着则冻结新实例（在任者优先），
      // 确认不可达才让新实例接班（旧代理退出后新代理可立即接力）。
      const activeAlive = await probeActive(leases.get(hb.proxyId), hb);
      const lease = leases.decide(hb, activeAlive);
      // 当前批中其他已 applied 的代理若其实例已死，先作废其证据（闸门不得凭旧证据放行）。
      for (const deadId of await collectDeadEvidence(engine, leases, hb)) {
        leases.markDead(deadId);
        console.log(`[publisher] 代理 ${deadId} 的在任实例已不可达，作废其实际生效证据（等待继任实例确认）`);
      }
      if (!lease.isActive) {
        // 迟到心跳：只记录“它还在”，绝不更新实际生效版本/缓存/统计，也拿不到命令。
        const stale = registry.get(hb.proxyId);
        if (stale) stale.lastSeen = now;
        const fencedResponse: HeartbeatResponse = {
          command: { kind: 'none' },
          invalidations: store.state.invalidations,
          serverTime: now,
          role: 'standby',
          leaseGeneration: lease.generation,
          fenced: true,
          isActive: false,
          activeInstanceId: lease.activeInstanceId ?? undefined,
        };
        sendJson(res, 200, fencedResponse);
        return;
      }

      // 2) active 实例：采纳其上报（本地登记 + 持久化最后采纳配置），再推进发布状态机。
      leases.accept(hb);
      const previous = registry.get(hb.proxyId);
      const leaseRec = leases.get(hb.proxyId);
      const entry: ProxyRegistryEntry = {
        proxyId: hb.proxyId,
        instanceId: hb.instanceId,
        leaseGeneration: lease.generation,
        leaseExpiresAt: leaseRec?.leaseExpiresAt,
        activeSince: lease.changed || previous?.instanceId !== hb.instanceId
          ? now
          : (previous?.activeSince ?? now),
        lastSeen: now,
        lastActiveSeen: now,
        applied: hb.applied,
        cache: hb.cache ?? null,
        stats: hb.stats ?? null,
        uptimeMs: hb.uptimeMs,
        pid: hb.pid,
        port: hb.port,
        baseUrl: hb.baseUrl,
        online: true,
      };
      if (lease.changed) {
        console.log(
          `[publisher] 代理 ${hb.proxyId} active 实例换代 -> ${(hb.instanceId ?? '').slice(0, 8) || '-'} gen=${lease.generation}`,
        );
      }
      registry.set(hb.proxyId, entry);

      const command = engine.handleHeartbeat(hb, lease);
      const response: HeartbeatResponse = {
        command,
        invalidations: store.state.invalidations,
        serverTime: now,
        role: 'active',
        leaseGeneration: lease.generation,
        fenced: false,
        isActive: true,
        activeInstanceId: lease.activeInstanceId ?? undefined,
        // active 继任实例在首个请求前恢复“发布器最后一次采纳的配置”（可见即已生效）。
        lastAcceptedConfig: leases.acceptedConfig(hb.proxyId),
      };
      sendJson(res, 200, response);
      return;
    }

    // ---------- 维护者管理面 ----------
    if (p === '/admin/state' && method === 'GET') {
      const now = Date.now();
      sendJson(res, 200, {
        state: store.state,
        proxies: [...registry.values()].map((e) => publicProxy(e, now)),
      });
      return;
    }

    if (p === '/admin/proxies' && method === 'GET') {
      const now = Date.now();
      sendJson(res, 200, { proxies: [...registry.values()].map((e) => publicProxy(e, now)) });
      return;
    }

    if (p === '/admin/invalidations' && method === 'GET') {
      sendJson(res, 200, { invalidations: store.state.invalidations });
      return;
    }

    if (p === '/admin/invalidations' && method === 'POST') {
      const body = (await readJsonBody(req)) as { assetId?: string; reason?: string };
      const rec = engine.confirmInvalidation(body.assetId ?? '', body.reason);
      console.log(`[publisher] 确认缓存失效 asset=${rec.assetId} epoch=${rec.epoch} seq=${rec.seq}`);
      sendJson(res, 201, { invalidation: rec });
      return;
    }

    if (p === '/admin/releases' && method === 'GET') {
      sendJson(res, 200, { releases: engine.list() });
      return;
    }

    if (p === '/admin/releases' && method === 'POST') {
      const spec = (await readJsonBody(req)) as ReleaseSpec;
      const rec = engine.createRelease(spec);
      console.log(`[publisher] 创建发布 ${rec.id} target=${rec.targetVersion} batches=${rec.batches.length}`);
      sendJson(res, 201, { release: rec });
      return;
    }

    const releaseAction = p.match(/^\/admin\/releases\/([^/]+)\/(pause|resume|rollback)$/);
    if (releaseAction && method === 'POST') {
      const id = decodeURIComponent(releaseAction[1]!);
      const action = releaseAction[2];
      const rec =
        action === 'pause' ? engine.pause(id) : action === 'resume' ? engine.resume(id) : engine.rollback(id);
      console.log(`[publisher] 发布 ${id} 执行 ${action} -> status=${rec.status}`);
      sendJson(res, 200, { release: rec });
      return;
    }

    const releaseGet = p.match(/^\/admin\/releases\/([^/]+)$/);
    if (releaseGet && method === 'GET') {
      const id = decodeURIComponent(releaseGet[1]!);
      const rec = engine.get(id);
      const now = Date.now();
      const live = Object.keys(rec.proxies)
        .map((pid) => registry.get(pid))
        .filter((e): e is ProxyRegistryEntry => Boolean(e))
        .map((e) => publicProxy(e, now));
      sendJson(res, 200, { release: rec, live });
      return;
    }

    sendJson(res, 404, { error: `${method} ${p} 不存在` });
  }

  return {
    server,
    engine,
    leases,
    registry,
    refreshLeases: () => leases.refreshLiveness(instanceAlive),
    async start(port: number) {
      await new Promise<void>((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, '127.0.0.1', () => resolve());
      });
      return server;
    },
    async stop() {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
