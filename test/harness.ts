import { spawn, type ChildProcess } from 'node:child_process';
import { createWriteStream, existsSync, mkdirSync, readFileSync, rmSync, unlinkSync } from 'node:fs';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createServer as createNetServer } from 'node:net';
import { sleep, waitFor } from '../src/shared/util.ts';
import type {
  InvalidationRecord,
  ProxyRegistryEntry,
  ReleaseRecord,
  ReleaseSpec,
} from '../src/shared/types.ts';
import type { AddHeartbeatFaultInput, HeartbeatFaultRule } from '../src/shared/faults.ts';

export const PROJECT_ROOT = resolve(import.meta.dirname, '..');
const NODE = process.execPath;
const TS_FLAG = '--experimental-strip-types';

export interface HttpResponse {
  status: number;
  headers: Headers;
  /** 已读取的响应体文本（调用方式：await r.text()）。 */
  text: () => Promise<string>;
  json: any;
}

export async function httpRequest(url: string, init?: RequestInit): Promise<HttpResponse> {
  const res = await fetch(url, init);
  const text = await res.text();
  let json: any = null;
  if (text) {
    try {
      json = JSON.parse(text);
    } catch {
      json = null;
    }
  }
  return { status: res.status, headers: res.headers, text: async () => text, json };
}

export async function getJson<T = any>(url: string): Promise<{ status: number; data: T }> {
  const r = await httpRequest(url);
  return { status: r.status, data: r.json as T };
}

export async function postJson<T = any>(url: string, body: unknown): Promise<{ status: number; data: T }> {
  const r = await httpRequest(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  return { status: r.status, data: r.json as T };
}

export async function putJson<T = any>(url: string, body: unknown): Promise<{ status: number; data: T }> {
  const r = await httpRequest(url, {
    method: 'PUT',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  return { status: r.status, data: r.json as T };
}

export function pickFreePort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const srv = createNetServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (addr && typeof addr === 'object') {
        const port = addr.port;
        srv.close(() => resolvePort(port));
      } else {
        reject(new Error('无法分配端口'));
      }
    });
  });
}

class Service {
  proc: ChildProcess | null = null;
  port = 0;
  private tailLines: string[] = [];
  private logStream: ReturnType<typeof createWriteStream> | null = null;
  readonly name: string;
  private readonly scriptRel: string;
  private args: string[];
  readonly portFile: string;
  readonly logFile: string;

  constructor(
    name: string,
    scriptRel: string,
    args: string[],
    portFile: string,
    logFile: string,
  ) {
    this.name = name;
    this.scriptRel = scriptRel;
    this.args = args;
    this.portFile = portFile;
    this.logFile = logFile;
  }

  get pid(): number | undefined {
    return this.proc?.pid;
  }

  async start(): Promise<void> {
    rmSync(this.portFile, { force: true });
    this.logStream = createWriteStream(this.logFile, { flags: 'a' });
    this.proc = spawn(NODE, [TS_FLAG, resolve(PROJECT_ROOT, this.scriptRel), ...this.args], {
      cwd: PROJECT_ROOT,
      env: { ...process.env, FORCE_COLOR: '0' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const pipe = (chunk: Buffer): void => {
      const s = chunk.toString();
      this.logStream?.write(s);
      for (const line of s.split(/\r?\n/)) {
        if (line.trim().length > 0) {
          this.tailLines.push(line);
          if (this.tailLines.length > 120) this.tailLines.shift();
        }
      }
    };
    this.proc.stdout?.on('data', pipe);
    this.proc.stderr?.on('data', pipe);
    this.proc.on('exit', (code, signal) => {
      this.tailLines.push(`[process exited code=${code} signal=${signal}]`);
    });

    await waitFor(
      () => {
        try {
          if (!existsSync(this.portFile)) return false;
          const j = JSON.parse(readFileSync(this.portFile, 'utf8')) as { port: number };
          this.port = j.port;
          return this.port > 0;
        } catch {
          return false;
        }
      },
      { timeoutMs: 15_000, intervalMs: 20, label: `${this.name} 端口文件` },
    );
  }

  async waitHealth(path: string, timeoutMs = 15_000): Promise<void> {
    await waitFor(
      async () => {
        try {
          const r = await httpRequest(`http://127.0.0.1:${this.port}${path}`);
          return r.status === 200;
        } catch {
          return false;
        }
      },
      { timeoutMs, intervalMs: 30, label: `${this.name} health ${path}` },
    );
  }

  async stop(): Promise<void> {
    const proc = this.proc;
    if (!proc || proc.exitCode !== null || proc.signalCode !== null) {
      this.proc = null;
      try { unlinkSync(this.portFile); } catch { /* ignore */ }
      this.logStream?.end();
      return;
    }
    const exited = new Promise<void>((resolveExit) => proc.once('exit', () => resolveExit()));
    proc.kill('SIGTERM');
    await Promise.race([
      exited,
      sleep(6_000).then(() => {
        try { proc.kill('SIGKILL'); } catch { /* ignore */ }
      }),
    ]);
    await exited;
    this.proc = null;
    try { unlinkSync(this.portFile); } catch { /* ignore */ }
    this.logStream?.end();
    this.logStream = null;
  }

  tail(count = 40): string {
    return this.tailLines.slice(-count).join('\n');
  }
}

export interface ProxyStartOptions {
  applyDelayMs?: number;
  pollMs?: number;
}

/** 测试栈：一个模拟上游 + 一个发布器 + 三个代理，全部真实子进程。 */
export class Harness {
  readonly runDir: string;
  readonly logsDir: string;
  readonly services = new Map<string, Service>();
  readonly proxyUrls = new Map<string, string>();
  readonly proxyCacheDirs = new Map<string, string>();
  private readonly proxyOptions = new Map<string, Required<ProxyStartOptions>>();
  upstreamUrl = '';
  publisherUrl = '';
  upstreamPort = 0;
  publisherPort = 0;

  constructor() {
    this.runDir = mkdtempSync(join(tmpdir(), 'mc-cache-e2e-'));
    this.logsDir = join(this.runDir, 'logs');
    mkdirSync(join(this.runDir, 'ports'), { recursive: true });
    mkdirSync(join(this.runDir, 'data'), { recursive: true });
    mkdirSync(this.logsDir, { recursive: true });
  }

  dir(...parts: string[]): string {
    const p = join(this.runDir, ...parts);
    mkdirSync(p, { recursive: true });
    return p;
  }

  portFile(name: string): string {
    return join(this.runDir, 'ports', `${name}.port.json`);
  }

  logFile(name: string): string {
    return join(this.logsDir, `${name}.log`);
  }

  async startService(
    name: string,
    scriptRel: string,
    args: string[],
  ): Promise<Service> {
    const svc = new Service(name, scriptRel, args, this.portFile(name), this.logFile(name));
    this.services.set(name, svc);
    await svc.start();
    return svc;
  }

  async bootstrap(): Promise<void> {
    this.upstreamPort = await pickFreePort();
    this.publisherPort = await pickFreePort();
    this.upstreamUrl = `http://127.0.0.1:${this.upstreamPort}`;
    this.publisherUrl = `http://127.0.0.1:${this.publisherPort}`;

    const upstream = await this.startService('upstream', 'src/upstream/main.ts', [
      '--port', String(this.upstreamPort),
      '--data-dir', this.dir('data', 'upstream'),
      '--port-file', this.portFile('upstream'),
    ]);
    await upstream.waitHealth('/healthz');

    const publisher = await this.startService('publisher', 'src/publisher/main.ts', [
      '--port', String(this.publisherPort),
      '--data-dir', this.dir('data', 'publisher'),
      '--port-file', this.portFile('publisher'),
    ]);
    await publisher.waitHealth('/healthz');

    for (const id of ['p1', 'p2', 'p3']) {
      await this.startProxy(id, { applyDelayMs: 0, pollMs: 40 });
    }
  }

  async startProxy(id: string, opts: ProxyStartOptions = {}): Promise<void> {
    const full: Required<ProxyStartOptions> = {
      applyDelayMs: opts.applyDelayMs ?? 0,
      pollMs: opts.pollMs ?? 40,
    };
    this.proxyOptions.set(id, full);
    const name = `proxy-${id}`;
    const cacheDir = this.dir('data', `proxy-${id}`);
    this.proxyCacheDirs.set(id, cacheDir);
    const svc = await this.startService(name, 'src/proxy/main.ts', [
      '--id', id,
      '--port', '0',
      '--publisher', this.publisherUrl,
      '--upstream', this.upstreamUrl,
      '--cache-dir', cacheDir,
      '--poll-ms', String(full.pollMs),
      '--apply-delay-ms', String(full.applyDelayMs),
      '--port-file', this.portFile(name),
    ]);
    await svc.waitHealth('/__proxy/healthz');
    this.proxyUrls.set(id, `http://127.0.0.1:${svc.port}`);
  }

  async restartProxy(id: string, opts?: ProxyStartOptions): Promise<void> {
    const old = this.services.get(`proxy-${id}`);
    await old?.stop();
    this.services.delete(`proxy-${id}`);
    await this.startProxy(id, opts ?? this.proxyOptions.get(id) ?? {});
  }

  async stopPublisher(): Promise<void> {
    await this.services.get('publisher')?.stop();
  }

  async startPublisher(): Promise<void> {
    // 复用同一固定端口与同一数据目录，模拟发布器重启接手。
    const svc = await this.startService('publisher', 'src/publisher/main.ts', [
      '--port', String(this.publisherPort),
      '--data-dir', join(this.runDir, 'data', 'publisher'),
      '--port-file', this.portFile('publisher'),
    ]);
    await svc.waitHealth('/healthz');
  }

  async stopProxy(id: string): Promise<void> {
    await this.services.get(`proxy-${id}`)?.stop();
  }

  isProxyRunning(id: string): boolean {
    const svc = this.services.get(`proxy-${id}`);
    return Boolean(svc?.proc && svc.proc.exitCode === null && svc.proc.signalCode === null);
  }

  proxyUrl(id: string): string {
    const u = this.proxyUrls.get(id);
    if (!u) throw new Error(`未知代理 ${id}`);
    return u;
  }

  async stopAll(): Promise<void> {
    for (const svc of [...this.services.values()].reverse()) {
      await svc.stop().catch(() => undefined);
    }
    this.services.clear();
  }

  dumpLogs(): string {
    const parts: string[] = [];
    for (const [name, svc] of this.services) {
      parts.push(`----- logs: ${name} (${this.logFile(name)}) -----\n${svc.tail(50)}`);
    }
    return parts.join('\n\n');
  }

  // ---------------- 业务 API 便捷封装 ----------------

  async createRelease(spec: ReleaseSpec): Promise<ReleaseRecord> {
    const r = await postJson<{ release: ReleaseRecord }>(`${this.publisherUrl}/admin/releases`, spec);
    if (r.status >= 400) throw new Error(`createRelease failed ${r.status}: ${JSON.stringify(r.data)}`);
    return r.data.release;
  }

  async releaseAction(id: string, action: 'pause' | 'resume' | 'rollback'): Promise<ReleaseRecord> {
    const r = await postJson<{ release: ReleaseRecord }>(
      `${this.publisherUrl}/admin/releases/${encodeURIComponent(id)}/${action}`,
      {},
    );
    if (r.status >= 400) throw new Error(`${action} failed ${r.status}: ${JSON.stringify(r.data)}`);
    return r.data.release;
  }

  async getRelease(id: string): Promise<{ release: ReleaseRecord; live: ProxyRegistryEntry[] }> {
    const r = await getJson<{ release: ReleaseRecord; live: ProxyRegistryEntry[] }>(
      `${this.publisherUrl}/admin/releases/${encodeURIComponent(id)}`,
    );
    return r.data;
  }

  async listReleases(): Promise<ReleaseRecord[]> {
    const r = await getJson<{ releases: ReleaseRecord[] }>(`${this.publisherUrl}/admin/releases`);
    return r.data.releases;
  }

  async listProxies(): Promise<ProxyRegistryEntry[]> {
    const r = await getJson<{ proxies: ProxyRegistryEntry[] }>(`${this.publisherUrl}/admin/proxies`);
    return r.data.proxies;
  }

  async invalidate(assetId: string, reason?: string): Promise<InvalidationRecord> {
    const r = await postJson<{ invalidation: InvalidationRecord }>(
      `${this.publisherUrl}/admin/invalidations`,
      { assetId, reason },
    );
    if (r.status >= 400) throw new Error(`invalidate failed ${r.status}: ${JSON.stringify(r.data)}`);
    return r.data.invalidation;
  }

  async listInvalidations(): Promise<InvalidationRecord[]> {
    const r = await getJson<{ invalidations: InvalidationRecord[] }>(`${this.publisherUrl}/admin/invalidations`);
    return r.data.invalidations;
  }

  // ---------------- 故障注入（响应丢失 / 延迟） ----------------

  /** 在发布器上添加一条心跳响应故障规则，返回带 id/hits/remaining 的规则。 */
  async addPublisherFault(input: AddHeartbeatFaultInput): Promise<HeartbeatFaultRule> {
    const r = await postJson<{ rule: HeartbeatFaultRule }>(
      `${this.publisherUrl}/__test/faults/heartbeat`,
      input,
    );
    if (r.status >= 400) throw new Error(`addPublisherFault failed ${r.status}: ${JSON.stringify(r.data)}`);
    return r.data.rule;
  }

  async listPublisherFaults(): Promise<HeartbeatFaultRule[]> {
    const r = await getJson<{ rules: HeartbeatFaultRule[] }>(`${this.publisherUrl}/__test/faults`);
    return r.data.rules;
  }

  async resetPublisherFaults(): Promise<void> {
    await postJson(`${this.publisherUrl}/__test/faults/reset`, {});
  }

  /** 等待某条故障规则至少命中 minHits 次（响应确实被丢弃/延迟）。 */
  async waitFaultHits(ruleId: string, minHits = 1, timeoutMs = 8_000): Promise<HeartbeatFaultRule> {
    await waitFor(
      async () => {
        const rule = (await this.listPublisherFaults()).find((r) => r.id === ruleId);
        return Boolean(rule && rule.hits >= minHits);
      },
      { timeoutMs, intervalMs: 20, label: `故障规则 ${ruleId} 命中 ${minHits} 次` },
    );
    const rule = (await this.listPublisherFaults()).find((r) => r.id === ruleId);
    if (!rule) throw new Error(`故障规则 ${ruleId} 不存在`);
    return rule;
  }

  /** 读取某个服务的完整日志文件（用于断言“某条配置从未生效”等）。 */
  readServiceLog(name: string): string {
    try {
      return readFileSync(this.logFile(name), 'utf8');
    } catch {
      return '';
    }
  }

  async upstreamUpdate(assetId: string, patch: { content?: string; contentType?: string; delayMs?: number }): Promise<void> {
    const r = await putJson(`${this.upstreamUrl}/__admin/assets/${encodeURIComponent(assetId)}`, patch);
    if (r.status >= 400) throw new Error(`upstreamUpdate failed ${r.status}: ${JSON.stringify(r.data)}`);
  }

  async proxyGet(proxyId: string, path: string): Promise<HttpResponse> {
    return httpRequest(`${this.proxyUrl(proxyId)}${path}`);
  }

  async proxyStatus(proxyId: string): Promise<any> {
    const r = await getJson(`${this.proxyUrl(proxyId)}/__proxy/status`);
    return r.data;
  }

  async proxyReads(proxyId: string, limit = 300): Promise<any[]> {
    const r = await getJson<{ reads: any[] }>(`${this.proxyUrl(proxyId)}/__proxy/reads?limit=${limit}`);
    return r.data.reads;
  }

  async runCli(args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
    return new Promise((resolveCli) => {
      let stdout = '';
      let stderr = '';
      const child = spawn(NODE, [TS_FLAG, resolve(PROJECT_ROOT, 'src/cli/main.ts'), ...args], {
        cwd: PROJECT_ROOT,
        env: process.env,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      child.stdout?.on('data', (c: Buffer) => { stdout += c.toString(); });
      child.stderr?.on('data', (c: Buffer) => { stderr += c.toString(); });
      child.on('exit', (code) => resolveCli({ code: code ?? -1, stdout, stderr }));
    });
  }
}

/** 轮询直到发布单达到指定状态（带超时与清晰错误）。 */
export async function waitReleaseStatus(
  h: Harness,
  id: string,
  statuses: ReleaseRecord['status'] | ReleaseRecord['status'][],
  timeoutMs = 20_000,
): Promise<ReleaseRecord> {
  const set = new Set(Array.isArray(statuses) ? statuses : [statuses]);
  await waitFor(
    async () => {
      const { release } = await h.getRelease(id);
      return set.has(release.status);
    },
    { timeoutMs, intervalMs: 30, label: `发布 ${id} 状态达到 ${[...set].join('/')}` },
  );
  return (await h.getRelease(id)).release;
}

/** 等待某代理在发布单中的阶段。 */
export async function waitProxyPhase(
  h: Harness,
  releaseId: string,
  proxyId: string,
  phase: string,
  timeoutMs = 15_000,
): Promise<void> {
  await waitFor(
    async () => {
      const { release } = await h.getRelease(releaseId);
      return release.proxies[proxyId]?.phase === phase;
    },
    { timeoutMs, intervalMs: 25, label: `${releaseId}/${proxyId} phase=${phase}` },
  );
}

export { sleep };
