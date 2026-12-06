import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync, renameSync, mkdirSync } from 'node:fs';
import { mkdir, rename, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import type { PreheatItem, RouteSpec } from './types.ts';

export const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

export function nowMs(): number {
  return Date.now();
}

/** 稳定的短哈希，用于配置版本键。 */
export function hashRoutes(routes: RouteSpec[]): string {
  const canonical = routes
    .map((r) => `${r.path}=>${r.assetId}@${r.ttlSeconds}`)
    .sort()
    .join('|');
  return createHash('sha1').update(canonical).digest('hex').slice(0, 10);
}

/** 配置版本键：携带发布单 id、维护者版本标签与路由哈希，天然幂等且可追溯。 */
export function applyConfigVersion(releaseId: string, targetVersion: string, routes: RouteSpec[]): string {
  return `cfg:${releaseId}:${targetVersion}:${hashRoutes(routes)}`;
}

/**
 * 由目标路由推导预热素材清单：
 * 同一素材被多条路由引用时只预热一次，TTL 取最小值（最严格的新鲜期），
 * 保证按任何一条目标路由读取时该副本都仍然新鲜。
 */
export function preheatItems(routes: RouteSpec[]): PreheatItem[] {
  const map = new Map<string, number>();
  for (const r of routes) {
    const prev = map.get(r.assetId);
    if (prev === undefined || r.ttlSeconds < prev) map.set(r.assetId, r.ttlSeconds);
  }
  return [...map.entries()]
    .map(([assetId, ttlSeconds]) => ({ assetId, ttlSeconds }))
    .sort((a, b) => a.assetId.localeCompare(b.assetId));
}

/**
 * 路由匹配：精确路径优先；其次最长的 /* 前缀。
 * 在请求接入时同步调用一次，之后整个请求持有返回的 RouteSpec（接入时配置快照）。
 */
export function matchRoute(routes: RouteSpec[], pathname: string): RouteSpec | null {
  let best: RouteSpec | null = null;
  for (const route of routes) {
    if (route.path.endsWith('/*')) {
      const prefix = route.path.slice(0, -1); // 去掉 '*'，保留 '/'
      if (pathname.startsWith(prefix)) {
        if (!best || route.path.length > best.path.length) best = route;
      }
    } else if (route.path === pathname) {
      return route; // 精确匹配立即命中（精确优先）
    }
  }
  return best;
}

export function safeAssetFile(assetId: string): string {
  return assetId.replace(/[^A-Za-z0-9._-]/g, '_');
}

/** 原子写 JSON：先写同目录临时文件再 rename，避免重启读到半截文件。 */
export async function writeJsonAtomic(file: string, value: unknown): Promise<void> {
  await mkdir(dirname(file), { recursive: true });
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  await writeFile(tmp, JSON.stringify(value, null, 2), 'utf8');
  await rename(tmp, file);
}

/** 同步原子写：发布器状态机每次变更后立即落盘，保证进程被杀也能接手。 */
export function writeJsonAtomicSync(file: string, value: unknown): void {
  mkdirSync(dirname(file), { recursive: true });
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  writeFileSync(tmp, JSON.stringify(value, null, 2), 'utf8');
  renameSync(tmp, file);
}

export async function writeBufferAtomic(file: string, body: Buffer): Promise<void> {
  await mkdir(dirname(file), { recursive: true });
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  await writeFile(tmp, body);
  await rename(tmp, file);
}

export function readJsonFile<T>(file: string): T | null {
  // 同步读取用于启动加载；文件不存在或损坏时返回 null，由调用方决定初始化。
  try {
    return JSON.parse(readFileSync(file, 'utf8')) as T;
  } catch {
    return null;
  }
}

export interface JsonResponse {
  status: number;
  headers: Record<string, string>;
  body: string;
  json: <T = unknown>() => Promise<T>;
}

/** 轻量 fetch 封装：超时 + JSON。 */
export async function httpJson<T = unknown>(
  method: string,
  url: string,
  payload?: unknown,
  timeoutMs = 10_000,
): Promise<{ status: number; data: T; raw: string }> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      method,
      headers: payload === undefined ? undefined : { 'content-type': 'application/json' },
      body: payload === undefined ? undefined : JSON.stringify(payload),
      signal: controller.signal,
    });
    const raw = await res.text();
    let data: unknown = null;
    if (raw) {
      try {
        data = JSON.parse(raw);
      } catch {
        data = raw;
      }
    }
    return { status: res.status, data: data as T, raw };
  } finally {
    clearTimeout(timer);
  }
}

export function parseArgs(argv: string[]): Record<string, string | boolean> {
  const out: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg.startsWith('--')) {
      const key = arg.slice(2);
      const next = argv[i + 1];
      if (next === undefined || next.startsWith('--')) {
        out[key] = true;
      } else {
        out[key] = next;
        i++;
      }
    }
  }
  return out;
}

export function requireArg(args: Record<string, string | boolean>, key: string): string {
  const v = args[key];
  if (typeof v !== 'string' || v.length === 0) {
    throw new Error(`缺少必需参数 --${key}`);
  }
  return v;
}

/** 等待条件成立，用于测试与运维轮询。 */
export async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  opts: { timeoutMs?: number; intervalMs?: number; label?: string } = {},
): Promise<void> {
  const timeoutMs = opts.timeoutMs ?? 15_000;
  const intervalMs = opts.intervalMs ?? 50;
  const start = Date.now();
  // 先立即检查一次。
  for (;;) {
    if (await predicate()) return;
    if (Date.now() - start > timeoutMs) {
      throw new Error(`等待条件超时${opts.label ? `：${opts.label}` : ''}（${timeoutMs}ms）`);
    }
    await sleep(intervalMs);
  }
}

export function fmtTime(ts: number): string {
  return new Date(ts).toISOString().replace('T', ' ').slice(0, 19) + 'Z';
}
