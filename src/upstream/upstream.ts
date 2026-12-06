import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { writeJsonAtomic, readJsonFile, sleep } from '../shared/util.ts';

export interface UpstreamAssetMeta {
  id: string;
  revision: number;
  contentType: string;
  delayMs: number;
  updatedAt: number;
  size: number;
  /** 本进程内实际回源次数（缓存 HIT 不经过上游，可用于验证预热复用）。 */
  fetchCount: number;
}

interface StoredAsset extends UpstreamAssetMeta {
  content: string;
}

interface UpstreamPersistFile {
  assets: StoredAsset[];
}

export interface UpstreamOptions {
  dataDir: string;
  defaultDelayMs?: number;
}

/**
 * 模拟素材上游：
 * - GET /assets/:id            返回素材内容，带 X-Asset-Revision，可按素材延迟；
 * - PUT /__admin/assets/:id    更新内容（revision 单调 +1），可同时设置延迟；
 * - POST /__admin/assets/:id/delay  单独调整延迟；
 * - GET  /__admin/assets       列出素材元信息。
 * 状态持久化到 dataDir/assets.json，上游重启后内容/版本不丢。
 */
export class MockUpstream {
  private assets = new Map<string, StoredAsset>();
  private server: Server | null = null;
  private readonly persistFile: string;
  private readonly defaultDelayMs: number;
  private saveTimer: NodeJS.Timeout | null = null;

  constructor(opts: UpstreamOptions) {
    this.persistFile = `${opts.dataDir}/assets.json`;
    this.defaultDelayMs = opts.defaultDelayMs ?? 0;
    const loaded = readJsonFile<UpstreamPersistFile>(this.persistFile);
    if (loaded?.assets) {
      for (const a of loaded.assets) {
        // fetchCount 是纯运行期计数，不参与持久化，重启后从 0 重新统计。
        this.assets.set(a.id, { ...a, fetchCount: 0 });
      }
    }
  }

  /** 预置素材（若不存在则以 revision=1 写入；已存在则不动）。 */
  seed(id: string, content: string, contentType = 'text/plain'): StoredAsset {
    const existing = this.assets.get(id);
    if (existing) return existing;
    const asset: StoredAsset = {
      id,
      content,
      revision: 1,
      contentType,
      delayMs: this.defaultDelayMs,
      updatedAt: Date.now(),
      size: Buffer.byteLength(content, 'utf8'),
      fetchCount: 0,
    };
    this.assets.set(id, asset);
    void this.scheduleSave();
    return asset;
  }

  update(id: string, patch: { content?: string; contentType?: string; delayMs?: number }): StoredAsset {
    const current = this.assets.get(id);
    const base: StoredAsset = current ?? {
      id,
      content: '',
      revision: 0,
      contentType: 'text/plain',
      delayMs: this.defaultDelayMs,
      updatedAt: 0,
      size: 0,
      fetchCount: 0,
    };
    const next: StoredAsset = {
      ...base,
      revision: base.revision + 1,
      content: patch.content !== undefined ? patch.content : base.content,
      contentType: patch.contentType ?? base.contentType,
      delayMs: patch.delayMs !== undefined ? Math.max(0, patch.delayMs) : base.delayMs,
      updatedAt: Date.now(),
      size: Buffer.byteLength(patch.content ?? base.content, 'utf8'),
    };
    this.assets.set(id, next);
    void this.scheduleSave();
    return next;
  }

  list(): UpstreamAssetMeta[] {
    return [...this.assets.values()].map(({ content: _content, ...meta }) => meta);
  }

  get(id: string): StoredAsset | undefined {
    return this.assets.get(id);
  }

  async start(port: number): Promise<Server> {
    this.server = createServer((req, res) => this.handle(req, res));
    await new Promise<void>((resolve, reject) => {
      this.server!.once('error', reject);
      this.server!.listen(port, '127.0.0.1', () => resolve());
    });
    return this.server;
  }

  async stop(): Promise<void> {
    if (this.saveTimer) clearTimeout(this.saveTimer);
    await this.flushSave();
    if (this.server) {
      await new Promise<void>((resolve) => this.server!.close(() => resolve()));
      this.server = null;
    }
  }

  private scheduleSave(): void {
    if (this.saveTimer) return;
    this.saveTimer = setTimeout(() => {
      this.saveTimer = null;
      void this.flushSave();
    }, 150);
  }

  private async flushSave(): Promise<void> {
    const data: UpstreamPersistFile = { assets: [...this.assets.values()] };
    await writeJsonAtomic(this.persistFile, data).catch(() => undefined);
  }

  private async readBody(req: IncomingMessage): Promise<string> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    return Buffer.concat(chunks).toString('utf8');
  }

  private sendJson(res: ServerResponse, status: number, value: unknown): void {
    const body = JSON.stringify(value, null, 2);
    res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
    res.end(body);
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const { pathname } = url;
    const method = req.method ?? 'GET';

    try {
      if (pathname === '/healthz') {
        this.sendJson(res, 200, { ok: true, role: 'mock-upstream', assets: this.assets.size });
        return;
      }

      if (pathname === '/__admin/assets' && method === 'GET') {
        this.sendJson(res, 200, { assets: this.list() });
        return;
      }

      const updateMatch = pathname.match(/^\/__admin\/assets\/([^/]+)$/);
      if (updateMatch && method === 'PUT') {
        const id = decodeURIComponent(updateMatch[1]!);
        const raw = await this.readBody(req);
        const patch = raw ? (JSON.parse(raw) as { content?: string; contentType?: string; delayMs?: number }) : {};
        const asset = this.update(id, patch);
        const { content: _c, ...meta } = asset;
        this.sendJson(res, 200, { ok: true, asset: meta });
        return;
      }

      const delayMatch = pathname.match(/^\/__admin\/assets\/([^/]+)\/delay$/);
      if (delayMatch && method === 'POST') {
        const id = decodeURIComponent(delayMatch[1]!);
        const raw = await this.readBody(req);
        const { delayMs } = JSON.parse(raw ?? '{}') as { delayMs?: number };
        if (typeof delayMs !== 'number') {
          this.sendJson(res, 400, { error: 'delayMs required' });
          return;
        }
        const asset = this.update(id, { delayMs });
        const { content: _c, ...meta } = asset;
        this.sendJson(res, 200, { ok: true, asset: meta });
        return;
      }

      const assetMatch = pathname.match(/^\/assets\/([^/]+)$/);
      if (assetMatch && method === 'GET') {
        const id = decodeURIComponent(assetMatch[1]!);
        const asset = this.assets.get(id);
        if (!asset) {
          this.sendJson(res, 404, { error: `asset not found: ${id}` });
          return;
        }
        // 模拟慢上游：延迟在回源路径上真实生效（缓存命中不经过这里）。
        if (asset.delayMs > 0) await sleep(asset.delayMs);
        asset.fetchCount += 1;
        res.writeHead(200, {
          'content-type': asset.contentType,
          'x-asset-id': asset.id,
          'x-asset-revision': String(asset.revision),
          'x-upstream-updated-at': String(asset.updatedAt),
          'cache-control': 'no-cache',
        });
        res.end(asset.content, 'utf8');
        return;
      }

      this.sendJson(res, 404, { error: `no such upstream route: ${method} ${pathname}` });
    } catch (err) {
      this.sendJson(res, 500, { error: (err as Error).message });
    }
  }
}
