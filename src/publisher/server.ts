import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type {
  HeartbeatRequest,
  HeartbeatResponse,
  ProxyRegistryEntry,
  ReleaseSpec,
} from '../shared/types.ts';
import { FaultManager, type AddHeartbeatFaultInput } from '../shared/faults.ts';
import { sleep } from '../shared/util.ts';
import { ApiError, ReleaseEngine } from './engine.ts';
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
  const faults = new FaultManager();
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

      // 测试故障注入：在响应离开发布器前模拟丢失/延迟（状态机已照常推进并落盘，
      // 与真实“服务端已处理、响应在网络中丢失”一致）。
      const fault = faults.match(hb.proxyId, command);
      if (fault) {
        faults.consume(fault);
        console.log(
          `[publisher][fault] rule=${fault.id} mode=${fault.mode} proxy=${hb.proxyId} `
          + `command=${command.kind} hits=${fault.hits}/${fault.remaining + fault.hits}`,
        );
        if (fault.mode === 'drop') {
          // 直接销毁连接：代理侧 fetch 失败并在下一次对账重发，命令幂等可自愈。
          res.socket?.destroy();
          return;
        }
        if (fault.delayMs > 0) await sleep(fault.delayMs);
      }

      sendJson(res, 200, response);
      return;
    }

    // ---------- 测试故障注入（仅 e2e/演练使用，无规则时不影响任何流量）----------
    if (p === '/__test/faults' && method === 'GET') {
      sendJson(res, 200, { rules: faults.list() });
      return;
    }

    if (p === '/__test/faults/heartbeat' && method === 'POST') {
      const body = (await readJsonBody(req)) as AddHeartbeatFaultInput;
      if (!body || (body.mode !== 'drop' && body.mode !== 'delay')) {
        throw new ApiError(400, '故障规则必须指定 mode=drop|delay');
      }
      const rule = faults.add(body);
      console.log(`[publisher][fault] 新增规则 ${rule.id}: mode=${rule.mode} proxy=${rule.proxyId ?? '*'} command=${rule.commandKind ?? '*'} remaining=${rule.remaining} delayMs=${rule.delayMs}`);
      sendJson(res, 201, { rule });
      return;
    }

    if (p === '/__test/faults/reset' && method === 'POST') {
      faults.reset();
      sendJson(res, 200, { ok: true });
      return;
    }

    const faultDelete = p.match(/^\/__test\/faults\/([^/]+)$/);
    if (faultDelete && method === 'DELETE') {
      const ok = faults.remove(decodeURIComponent(faultDelete[1]!));
      sendJson(res, ok ? 200 : 404, { ok });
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
