import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type {
  HeartbeatRequest,
  HeartbeatResponse,
  InvalidationRecord,
  ProxyRegistryEntry,
  ReleaseSpec,
} from '../shared/types.ts';
import { httpJson } from '../shared/util.ts';
import { ApiError, ReleaseEngine } from './engine.ts';
import type { PublisherStore } from './store.ts';

const ONLINE_WINDOW_MS = 1_500;
const PUSH_TIMEOUT_MS = 2_000;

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

function publicProxy(entry: ProxyRegistryEntry, now: number): ProxyRegistryEntry & { online: boolean; lastSeenAgoMs: number } {
  return { ...entry, online: now - entry.lastSeen <= ONLINE_WINDOW_MS, lastSeenAgoMs: now - entry.lastSeen };
}

export interface PublisherServerHandle {
  server: Server;
  engine: ReleaseEngine;
  registry: Map<string, ProxyRegistryEntry>;
  start: (port: number) => Promise<Server>;
  stop: () => Promise<void>;
}

export function createPublisherServer(store: PublisherStore): PublisherServerHandle {
  const engine = new ReleaseEngine(store.state, () => store.save());
  const registry = new Map<string, ProxyRegistryEntry>();

  /**
   * 把一条新确认的失效边界立即推送给所有可达代理，并等待它们应用完成。
   * 停机/不可达代理不会阻塞确认（连接被拒会快速失败，且有单请求超时）；
   * 它们重启后的首次对账会追平边界。返回明细供管理面与测试观察。
   */
  async function pushInvalidations(rec: InvalidationRecord): Promise<{
    pushed: string[];
    failed: Array<{ proxyId: string; error: string }>;
    skipped: string[];
  }> {
    const targets = [...registry.values()].filter((e) => {
      const port = Number(e.port ?? 0);
      return port > 0 || (e.baseUrl && !e.baseUrl.endsWith(':0'));
    });
    const pushed: string[] = [];
    const failed: Array<{ proxyId: string; error: string }> = [];
    const skipped: string[] = [];
    await Promise.all(
      targets.map(async (entry) => {
        // 优先心跳上报的 baseUrl，其端口为代理实际监听端口。
        const base = entry.baseUrl && !entry.baseUrl.endsWith(':0')
          ? entry.baseUrl
          : `http://127.0.0.1:${entry.port}`;
        try {
          const r = await httpJson(
            'POST',
            `${base}/__proxy/invalidations`,
            [rec],
            PUSH_TIMEOUT_MS,
          );
          if (r.status !== 200) throw new Error(`HTTP ${r.status}`);
          pushed.push(entry.proxyId);
        } catch (err) {
          failed.push({ proxyId: entry.proxyId, error: (err as Error).message });
        }
      }),
    );
    // 登记表中没有任何可用地址的代理（例如尚未完成一次真实端口的对账）记为跳过。
    for (const entry of registry.values()) {
      if (!targets.includes(entry)) skipped.push(entry.proxyId);
    }
    return { pushed, failed, skipped };
  }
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
      const entry: ProxyRegistryEntry = {
        proxyId: hb.proxyId,
        pid: hb.pid,
        port: hb.port,
        baseUrl: hb.baseUrl,
        lastSeen: now,
        applied: hb.applied,
        cache: hb.cache ?? null,
        stats: hb.stats ?? null,
        uptimeMs: hb.uptimeMs,
        online: true,
      };
      registry.set(hb.proxyId, entry);
      const command = engine.handleHeartbeat(hb);
      const response: HeartbeatResponse = {
        command,
        invalidations: store.state.invalidations,
        serverTime: now,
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
      // 立即推送到在线代理：确认成功返回时，在线代理已应用该边界（无需等下一轮轮询）。
      // 只推本次新增的失效记录；停机/不可达代理跳过，由其重启后的首次对账追平。
      const push = await pushInvalidations(rec);
      sendJson(res, 201, { invalidation: rec, push });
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
    registry,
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
