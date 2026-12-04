import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type {
  HeartbeatRequest,
  HeartbeatResponse,
  ProxyRegistryEntry,
  ReadLedgerBatch,
  ReleaseSpec,
} from '../shared/types.ts';
import { ApiError, ReleaseEngine } from './engine.ts';
import type { PublisherStore } from './store.ts';
import type { LedgerStore } from './ledger.ts';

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
  ledger: LedgerStore;
  start: (port: number) => Promise<Server>;
  stop: () => Promise<void>;
}

export function createPublisherServer(store: PublisherStore, ledger: LedgerStore): PublisherServerHandle {
  const engine = new ReleaseEngine(store.state, () => store.save());
  const registry = new Map<string, ProxyRegistryEntry>();
  // 测试故障注入：>0 时，下 N 个台账批次在“已持久化归档”后直接销毁连接、
  // 不返回回执，用于确定性验证“回执丢失 -> 代理重传 -> 发布器按 id 只归档一次”。
  const ledgerFault = { dropNextAck: 0, droppedAcks: 0 };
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

    // ---------- 代理读取台账：HTTP 接收 + 持久化 + 按代理查询 ----------
    if ((p === '/control/reads' || p === '/control/read-ledger' || p === '/admin/reads') && method === 'POST') {
      const body = (await readJsonBody(req)) as Partial<ReadLedgerBatch> & { reads?: unknown };
      const batch: ReadLedgerBatch = {
        proxyId: String(body.proxyId ?? ''),
        // 兼容 reads 字段名；记录结构与 LedgerRecord 一致（代理始终带 id/seq）。
        records: Array.isArray(body.records)
          ? (body.records as ReadLedgerBatch['records'])
          : Array.isArray(body.reads)
            ? (body.reads as ReadLedgerBatch['records'])
            : [],
        gaps: Array.isArray(body.gaps) ? (body.gaps as ReadLedgerBatch['gaps']) : [],
        sentAt: body.sentAt,
      };
      if (!batch.proxyId) throw new ApiError(400, '台账批次缺少 proxyId');
      // 先幂等归档并同步落盘；故障注入在归档之后销毁连接，模拟“回执丢失”。
      const ack = ledger.ingest(batch);
      if (ledgerFault.dropNextAck > 0) {
        ledgerFault.dropNextAck -= 1;
        ledgerFault.droppedAcks += 1;
        console.log(`[publisher] 台账故障注入：丢弃第 ${ledgerFault.droppedAcks} 个批次回执（已归档 ${ack.recordsArchived} 条）`);
        req.socket.destroy();
        return;
      }
      sendJson(res, 200, ack);
      return;
    }

    // 测试专用：武装/清除“丢弃台账回执”故障（仅本地 e2e 验证用）。
    if (p === '/__test/ledger-fault') {
      if (method === 'POST') {
        const body = (await readJsonBody(req)) as { dropNextAck?: number; clear?: boolean };
        if (body.clear) ledgerFault.dropNextAck = 0;
        else ledgerFault.dropNextAck = Math.max(0, Math.floor(Number(body.dropNextAck ?? 1)));
        sendJson(res, 200, { ok: true, dropNextAck: ledgerFault.dropNextAck, droppedAcks: ledgerFault.droppedAcks });
        return;
      }
      if (method === 'GET') {
        sendJson(res, 200, { ok: true, ...ledgerFault });
        return;
      }
    }

    if (p === '/admin/ledger/stats' && method === 'GET') {
      sendJson(res, 200, { stats: ledger.stats(), proxies: ledger.proxyIds().map((id) => ledger.proxySummary(id)) });
      return;
    }

    if (p === '/admin/ledger' && method === 'GET') {
      const proxyId = url.searchParams.get('proxyId') ?? url.searchParams.get('proxy');
      if (proxyId) {
        const limit = Number(url.searchParams.get('limit') ?? 500) || 500;
        const order = (url.searchParams.get('order') as 'asc' | 'desc') ?? 'desc';
        const q = ledger.query(proxyId, { limit, order });
        const summary = ledger.proxySummary(proxyId);
        // 同时返回 reads/records 两个键与 gaps/lostRanges 两个键，方便不同调用方。
        sendJson(res, 200, {
          proxyId,
          summary,
          total: q.total,
          reads: q.reads,
          records: q.reads,
          gaps: q.gaps,
          lostRanges: q.gaps.map((g) => ({ firstSeq: g.firstSeq, lastSeq: g.lastSeq, lostCount: g.lostCount })),
        });
        return;
      }
      sendJson(res, 200, { stats: ledger.stats(), proxies: ledger.proxyIds().map((id) => ledger.proxySummary(id)) });
      return;
    }

    const readsQuery = p === '/admin/reads' && method === 'GET';
    const readsPath = p.match(/^\/admin\/reads\/([^/]+)$/);
    const ledgerProxyPath = p.match(/^\/admin\/ledger\/([^/]+)(?:\/reads)?$/);
    const proxiesReadsPath = p.match(/^\/admin\/proxies\/([^/]+)\/reads$/);
    if (readsQuery || readsPath || ledgerProxyPath || proxiesReadsPath) {
      const proxyId =
        url.searchParams.get('proxyId') ??
        url.searchParams.get('proxy') ??
        readsPath?.[1] ??
        ledgerProxyPath?.[1] ??
        proxiesReadsPath?.[1] ??
        '';
      if (!proxyId) throw new ApiError(400, '请用 ?proxyId=<代理id> 或 /admin/reads/<代理id> 指定代理');
      const limit = Number(url.searchParams.get('limit') ?? 500) || 500;
      const order = (url.searchParams.get('order') as 'asc' | 'desc') ?? 'desc';
      const q = ledger.query(decodeURIComponent(proxyId), { limit, order });
      sendJson(res, 200, {
        proxyId: decodeURIComponent(proxyId),
        total: q.total,
        reads: q.reads,
        records: q.reads,
        gaps: q.gaps,
        lostRanges: q.gaps.map((g) => ({ firstSeq: g.firstSeq, lastSeq: g.lastSeq, lostCount: g.lostCount })),
      });
      return;
    }

    // ---------- 维护者管理面 ----------
    if (p === '/admin/state' && method === 'GET') {
      const now = Date.now();
      sendJson(res, 200, {
        state: store.state,
        ledger: ledger.stats(),
        proxies: [...registry.values()].map((e) => publicProxy(e, now)),
      });
      return;
    }

    if (p === '/admin/proxies' && method === 'GET') {
      const now = Date.now();
      const proxies = [...registry.values()].map((e) => ({
        ...publicProxy(e, now),
        ledger: ledger.proxySummary(e.proxyId),
      }));
      sendJson(res, 200, { proxies });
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
    ledger,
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
