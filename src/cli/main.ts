import { readFile } from 'node:fs/promises';
import type { InvalidationRecord, LedgerRecord, LedgerGap, ProxyRegistryEntry, ReleaseRecord } from '../shared/types.ts';
import { httpJson, parseArgs } from '../shared/util.ts';

const DEFAULT_PUBLISHER = 'http://127.0.0.1:8787';
const DEFAULT_UPSTREAM = 'http://127.0.0.1:9100';

function arg(args: Record<string, string | boolean>, key: string, fallback?: string): string {
  const v = args[key];
  if (typeof v === 'string') return v;
  if (fallback !== undefined) return fallback;
  throw new Error(`缺少必需参数 --${key}`);
}

function short(v: string | null | undefined, n = 22): string {
  if (!v) return '-';
  return v.length > n ? `${v.slice(0, n - 1)}…` : v;
}

function printRelease(rec: ReleaseRecord): void {
  console.log(`发布单 ${rec.id}  name=${rec.name ?? '-'}  target=${rec.targetVersion}  status=${rec.status}${rec.pauseRequested ? ' (pause-requested)' : ''}`);
  console.log(`  创建=${new Date(rec.createdAt).toISOString()}  更新=${new Date(rec.updatedAt).toISOString()}  批次游标=${rec.currentBatch}/${rec.batches.length}`);
  rec.batches.forEach((batch, i) => {
    console.log(`  批次 ${i}: ${batch.join(', ')}${i < rec.currentBatch ? '  [已放行]' : i === rec.currentBatch && rec.status === 'running' ? '  [进行中]' : ''}`);
  });
  console.log('  代理实际状态:');
  for (const pid of Object.keys(rec.proxies)) {
    const p = rec.proxies[pid]!;
    console.log(
      `    - ${pid.padEnd(10)} phase=${p.phase.padEnd(18)} applied=${short(p.appliedConfigVersion, 30)}` +
      `${p.rolledBackAt ? ` rolledBackAt=${new Date(p.rolledBackAt).toISOString()}` : ''}`,
    );
  }
  if (rec.events.length > 0) {
    console.log('  最近事件:');
    for (const e of rec.events.slice(-6)) {
      console.log(`    ${new Date(e.at).toISOString()}  ${e.type}${e.detail ? `  ${e.detail}` : ''}`);
    }
  }
}

async function cmdUpstreamUpdate(args: Record<string, string | boolean>): Promise<void> {
  const upstream = arg(args, 'upstream', DEFAULT_UPSTREAM);
  const asset = arg(args, 'asset');
  let content: string;
  if (typeof args['content-file'] === 'string') {
    content = await readFile(args['content-file'], 'utf8');
  } else {
    content = arg(args, 'content', '');
  }
  const body: Record<string, unknown> = { content };
  if (typeof args['content-type'] === 'string') body.contentType = args['content-type'];
  if (typeof args['delay-ms'] === 'string') body.delayMs = Number(args['delay-ms']);
  const { status, data } = await httpJson('PUT', `${upstream}/__admin/assets/${encodeURIComponent(asset)}`, body);
  if (status >= 400) throw new Error(`上游更新失败 HTTP ${status}: ${JSON.stringify(data)}`);
  const assetMeta = (data as { asset: { revision: number; delayMs: number; size: number } }).asset;
  console.log(`素材 ${asset} 已更新 -> revision=${assetMeta.revision} size=${assetMeta.size} delayMs=${assetMeta.delayMs}`);
}

async function cmdUpstreamList(args: Record<string, string | boolean>): Promise<void> {
  const upstream = arg(args, 'upstream', DEFAULT_UPSTREAM);
  const { data } = await httpJson<{ assets: Array<{ id: string; revision: number; contentType: string; delayMs: number; size: number }> }>(
    'GET', `${upstream}/__admin/assets`,
  );
  console.log('上游素材:');
  for (const a of data.assets) {
    console.log(`  - ${a.id.padEnd(16)} rev=${String(a.revision).padStart(3)} delay=${String(a.delayMs).padStart(4)}ms size=${a.size} type=${a.contentType}`);
  }
}

async function cmdReleaseCreate(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const file = arg(args, 'file');
  const spec = JSON.parse(await readFile(file, 'utf8'));
  const { status, data } = await httpJson<{ release: ReleaseRecord }>('POST', `${publisher}/admin/releases`, spec);
  if (status >= 400) throw new Error(`创建发布失败 HTTP ${status}: ${JSON.stringify(data)}`);
  printRelease(data.release);
}

async function cmdReleaseList(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const { data } = await httpJson<{ releases: ReleaseRecord[] }>('GET', `${publisher}/admin/releases`);
  if (data.releases.length === 0) {
    console.log('暂无发布单。用 release-create --file release.json 创建。');
    return;
  }
  for (const r of data.releases) {
    console.log(`${r.id}  target=${r.targetVersion.padEnd(12)} status=${r.status.padEnd(13)} batches=${r.batches.length}  name=${r.name ?? '-'}`);
  }
}

async function cmdReleaseGet(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const id = arg(args, 'id');
  const { status, data } = await httpJson<{ release: ReleaseRecord; live: ProxyRegistryEntry[] }>(
    'GET', `${publisher}/admin/releases/${encodeURIComponent(id)}`,
  );
  if (status >= 400) throw new Error(JSON.stringify(data));
  printRelease(data.release);
  console.log('\n代理实时心跳:');
  for (const p of data.live) {
    console.log(
      `  - ${p.proxyId.padEnd(10)} ${p.online ? 'online ' : 'OFFLINE'} ago=${p.lastSeenAgoMs}ms ` +
      `target=${p.applied?.targetVersion ?? '-'} cfg=${short(p.applied?.configVersion, 34)} cacheAssets=${p.cache?.entries.length ?? 0}`,
    );
  }
}

async function cmdAction(args: Record<string, string | boolean>, action: 'pause' | 'resume' | 'rollback'): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const id = arg(args, 'id');
  const { status, data } = await httpJson<{ release: ReleaseRecord }>(
    'POST', `${publisher}/admin/releases/${encodeURIComponent(id)}/${action}`,
  );
  if (status >= 400) throw new Error(`${action} 失败 HTTP ${status}: ${JSON.stringify(data)}`);
  console.log(`已请求 ${action}，发布单当前状态: ${data.release.status}`);
  printRelease(data.release);
}

async function cmdInvalidate(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const asset = arg(args, 'asset');
  const reason = typeof args.reason === 'string' ? args.reason : 'maintainer confirmed';
  const { status, data } = await httpJson<{ invalidation: InvalidationRecord }>(
    'POST', `${publisher}/admin/invalidations`, { assetId: asset, reason },
  );
  if (status >= 400) throw new Error(JSON.stringify(data));
  console.log(`失效边界已确认: asset=${data.invalidation.assetId} epoch=${data.invalidation.epoch} seq=${data.invalidation.seq} at=${new Date(data.invalidation.confirmedAt).toISOString()}`);
  console.log('代理下次对账（或重启首同步）后将清除该素材旧缓存，之后的请求一律回源到边界之后的结果。');
}

async function cmdInvalidations(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const { data } = await httpJson<{ invalidations: InvalidationRecord[] }>('GET', `${publisher}/admin/invalidations`);
  if (data.invalidations.length === 0) console.log('暂无失效记录。');
  for (const r of data.invalidations) {
    console.log(`epoch=${String(r.epoch).padStart(3)} asset=${r.assetId.padEnd(16)} seq=${r.seq} at=${new Date(r.confirmedAt).toISOString()}${r.reason ? ` reason=${r.reason}` : ''}`);
  }
}

async function cmdProxies(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const { data } = await httpJson<{ proxies: ProxyRegistryEntry[] }>('GET', `${publisher}/admin/proxies`);
  if (data.proxies.length === 0) {
    console.log('暂无代理注册（代理启动后会自动心跳注册）。');
    return;
  }
  console.log('代理列表（实际生效版本来自最近心跳上报）:');
  for (const p of data.proxies) {
    console.log(
      `  - ${p.proxyId.padEnd(10)} ${p.online ? 'online ' : 'OFFLINE'} ` +
      `port=${p.port ?? '-'} ago=${String(p.lastSeenAgoMs).padStart(6)}ms ` +
      `target=${(p.applied?.targetVersion ?? '-').padEnd(8)} cfg=${short(p.applied?.configVersion, 30)} ` +
      `hits=${p.stats?.hits ?? 0} misses=${p.stats?.misses ?? 0} cache=${p.cache?.entries.length ?? 0}`,
    );
  }
}

async function cmdReads(args: Record<string, string | boolean>): Promise<void> {
  const publisher = arg(args, 'publisher', DEFAULT_PUBLISHER);
  const proxyId = arg(args, 'proxy');
  const limit = Number(typeof args.limit === 'string' ? args.limit : '50') || 50;
  const { status, data } = await httpJson<{
    proxyId: string;
    total: number;
    reads: LedgerRecord[];
    gaps: LedgerGap[];
  }>('GET', `${publisher}/admin/reads?proxyId=${encodeURIComponent(proxyId)}&limit=${limit}`);
  if (status >= 400) throw new Error(JSON.stringify(data));
  console.log(`代理 ${data.proxyId} 读取台账（发布器持久化，共 ${data.total} 条，显示最近 ${data.reads.length} 条）:`);
  for (const r of data.reads) {
    console.log(
      `  #${String(r.seq).padStart(5)} ${new Date(r.atMs ?? Date.parse(r.at)).toISOString()} ` +
      `${r.cache.padEnd(8)} ${(r.assetId ?? '-').padEnd(14)} rev=${String(r.revision ?? '-').padStart(3)} ` +
      `${r.path.padEnd(18)} cfg=${short(r.configVersion, 34)}${r.targetVersion ? ` target=${r.targetVersion}` : ''}`,
    );
  }
  if (data.gaps.length > 0) {
    console.log('  溢出丢失区间（代理磁盘 300 条上限挤出，已随同步上报）:');
    for (const g of data.gaps) {
      console.log(`    gap seq=${g.firstSeq}..${g.lastSeq} lost=${g.lostCount} reason=${g.reason} at=${new Date(g.at).toISOString()}`);
    }
  }
  if (data.reads.length === 0 && data.gaps.length === 0) console.log('  （暂无台账记录）');
}

function usage(): void {
  console.log(`
素材缓存发布系统 CLI

用法:
  npm run cli -- upstream-update --asset <id> [--content <文本> | --content-file <文件>] [--delay-ms <毫秒>] [--upstream <url>]
  npm run cli -- upstream-list [--upstream <url>]
  npm run cli -- release-create --file <release.json> [--publisher <url>]
  npm run cli -- release-list [--publisher <url>]
  npm run cli -- release-get --id <rel-N> [--publisher <url>]
  npm run cli -- pause   --id <rel-N> [--publisher <url>]
  npm run cli -- resume  --id <rel-N> [--publisher <url>]
  npm run cli -- rollback --id <rel-N> [--publisher <url>]
  npm run cli -- invalidate --asset <assetId> [--reason <文本>] [--publisher <url>]
  npm run cli -- invalidations [--publisher <url>]
  npm run cli -- proxies [--publisher <url>]
  npm run cli -- reads --proxy <proxyId> [--limit <N>] [--publisher <url>]

默认地址: publisher=${DEFAULT_PUBLISHER}  upstream=${DEFAULT_UPSTREAM}
`);
}

async function main(): Promise<void> {
  const [command, ...rest] = process.argv.slice(2);
  const args = parseArgs(rest);
  switch (command) {
    case 'upstream-update': await cmdUpstreamUpdate(args); break;
    case 'upstream-list': await cmdUpstreamList(args); break;
    case 'release-create': await cmdReleaseCreate(args); break;
    case 'release-list': await cmdReleaseList(args); break;
    case 'release-get': await cmdReleaseGet(args); break;
    case 'pause': await cmdAction(args, 'pause'); break;
    case 'resume': await cmdAction(args, 'resume'); break;
    case 'rollback': await cmdAction(args, 'rollback'); break;
    case 'invalidate': await cmdInvalidate(args); break;
    case 'invalidations': await cmdInvalidations(args); break;
    case 'proxies': await cmdProxies(args); break;
    case 'reads': await cmdReads(args); break;
    case 'help': case '--help': case '-h': usage(); break;
    default:
      usage();
      throw new Error(`未知命令: ${command ?? '(空)'}`);
  }
}

main().catch((err) => {
  console.error(`CLI 错误: ${(err as Error).message}`);
  process.exit(1);
});
