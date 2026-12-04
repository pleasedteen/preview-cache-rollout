import { report } from '../assert.ts';
import { Harness, getJson, waitProxyPhase, waitReleaseStatus } from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import type { ReleaseSpec } from '../../src/shared/types.ts';

const ALPHA_R1 = 'ALPHA-R1-BODY';
const R4_SPEC: ReleaseSpec = {
  name: 'R4 故障接手后的稳定配置',
  targetVersion: 'v4',
  routes: [
    { path: '/alpha', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/beta', assetId: 'beta', ttlSeconds: 600 },
    { path: '/alpha-alias', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/delta', assetId: 'delta', ttlSeconds: 600 },
  ],
  batches: [['p1'], ['p2'], ['p3']],
};

export async function runTakeoverSuite(h: Harness): Promise<void> {
  report.group('第二组：故障接手（发布器重启 / 代理重启）');

  // 把 p1 恢复为快速启用；p2 用长启用延迟，把发布卡在“p2 命令已发出、尚未生效”的窗口。
  await h.restartProxy('p1', { applyDelayMs: 0, pollMs: 40 });
  await h.restartProxy('p2', { applyDelayMs: 1500, pollMs: 40 });

  const r4 = await h.createRelease(R4_SPEC);
  report.true('R4 创建成功', r4.id === 'rel-4', `实际 ${r4.id}`);

  await waitProxyPhase(h, r4.id, 'p1', 'applied', 10_000);
  await waitProxyPhase(h, r4.id, 'p2', 'commanded', 10_000);

  // ---- 发布器进程被杀（模拟崩溃/停机），此时 R4 未完成 ----
  const stateBefore = await getJson<{ state: { bootCount: number } }>(`${h.publisherUrl}/admin/state`);
  const bootsBefore = stateBefore.data.state.bootCount;
  await h.stopPublisher();

  let publisherDown = false;
  try {
    await fetch(`${h.publisherUrl}/healthz`, { signal: AbortSignal.timeout(1_500) });
  } catch {
    publisherDown = true;
  }
  report.true('发布器停机后健康检查不可达', publisherDown);

  // 发布器停机期间，已生效的 p1 继续按接入时配置与本地缓存接请求，不依赖控制面。
  {
    const r = await h.proxyGet('p1', '/alpha');
    report.eq('发布器停机期间 p1 仍正常服务 /alpha', r.status, 200);
    report.eq('p1 仍按 R4 映射读取 alpha r1 缓存', await r.text(), ALPHA_R1);
    report.true('响应仍带缓存状态', ['HIT', 'MISS'].includes(r.headers.get('x-cache-status') ?? ''));
  }

  // ---- 用同一数据目录、同一端口重启发布器：应接手 R4 ----
  await h.startPublisher();
  const stateAfter = await getJson<{ state: { bootCount: number } }>(`${h.publisherUrl}/admin/state`);
  report.true('发布器重启后 bootCount 递增（状态从磁盘加载）',
    stateAfter.data.state.bootCount >= bootsBefore + 1,
    `before=${bootsBefore} after=${stateAfter.data.state.bootCount}`);

  await waitReleaseStatus(h, r4.id, 'completed', 25_000);
  {
    const { release } = await h.getRelease(r4.id);
    report.eq('重启接手后 R4 最终 completed', release.status, 'completed');
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`重启接手后 ${pid} 阶段 applied`, release.proxies[pid]!.phase, 'applied');
      report.true(`${pid} 实际生效版本键属于 R4/v4`,
        (release.proxies[pid]!.appliedConfigVersion ?? '').includes(r4.id)
        && (release.proxies[pid]!.appliedConfigVersion ?? '').includes('v4'),
        release.proxies[pid]!.appliedConfigVersion ?? '');
    }
    const batchEvents = release.events.filter((e) => e.type === 'batch-completed').length;
    report.eq('三个批次的完成事件齐全（重启后状态机继续推进）', batchEvents, 3);
  }
  {
    const proxies = await h.listProxies();
    for (const pid of ['p1', 'p2', 'p3']) {
      const p = proxies.find((x) => x.proxyId === pid)!;
      report.eq(`发布器重启后重新收到 ${pid} 心跳且在线`, p.online, true);
      report.eq(`${pid} 上报 targetVersion=v4`, p.applied?.targetVersion, 'v4');
    }
  }

  // ---- 代理 p3 重启：配置与磁盘缓存都应续用，并重新注册 ----
  {
    const warm = await h.proxyGet('p3', '/alpha');
    report.eq('重启前 p3 /alpha 可读', warm.status, 200);
    const before = await h.proxyStatus('p3');
    const alphaBefore = (before.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'alpha');
    report.true('重启前 p3 磁盘上有 alpha 缓存条目', Boolean(alphaBefore), JSON.stringify(before.cacheEntries));

    await h.stopProxy('p3');
    await h.startProxy('p3'); // 同一 cache-dir、同一 id；端口重新分配并通过 port-file 发现

    const after = await h.proxyStatus('p3');
    report.eq('p3 重启后从磁盘恢复生效配置版本（R4/v4）',
      (after.config as { configVersion: string }).configVersion,
      (await h.getRelease(r4.id)).release.proxies.p3!.applyConfigVersion);
    report.eq('p3 重启后配置标签 targetVersion=v4',
      (after.config as { targetVersion?: string }).targetVersion, 'v4');

    const alphaAfter = (after.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'alpha');
    report.true('p3 重启后 alpha 缓存条目仍在', Boolean(alphaAfter));
    report.eq('缓存 fetchedAt 跨重启保持（同一份磁盘缓存）',
      alphaAfter?.fetchedAt, alphaBefore?.fetchedAt);
    report.eq('缓存版本仍为 revision=1', alphaAfter?.revision, 1);

    const r = await h.proxyGet('p3', '/alpha');
    report.eq('p3 重启后首个 /alpha 请求直接 HIT（缓存继续有效）',
      r.headers.get('x-cache-status'), 'HIT');
    report.eq('重启后 HIT 内容仍是 ALPHA-R1', await r.text(), ALPHA_R1);
    report.eq('重启后 HIT 的版本头 revision=1', r.headers.get('x-cache-revision'), '1');

    await waitForProxiesOnline(h, 'p3', 'v4');
  }

  // ---- 2c. 回退进行中发布器重启：未完成的回退也要被接手 ----
  // p2 仍带着 phase 2a 设置的 1500ms 启用延迟，用于制造“切换在途 + 回退在途”窗口。
  const rbSpec: ReleaseSpec = {
    name: 'R5 回退接手演练（仅改 /alpha 指向 gamma）',
    targetVersion: 'v-rb',
    routes: [
      { path: '/alpha', assetId: 'gamma', ttlSeconds: 600 },
      { path: '/beta', assetId: 'beta', ttlSeconds: 600 },
      { path: '/alpha-alias', assetId: 'alpha', ttlSeconds: 600 },
      { path: '/delta', assetId: 'delta', ttlSeconds: 600 },
    ],
    batches: [['p1'], ['p2'], ['p3']],
  };
  const rbRel = await h.createRelease(rbSpec);
  report.true('回退演练发布单创建成功', rbRel.id.startsWith('rel-'), `实际 ${rbRel.id}`);

  await waitProxyPhase(h, rbRel.id, 'p1', 'applied', 10_000);
  await waitProxyPhase(h, rbRel.id, 'p2', 'commanded', 10_000);
  await h.releaseAction(rbRel.id, 'rollback');

  // 回退已持久化但尚未全部完成时，杀掉并重启发布器。
  await h.stopPublisher();
  await h.startPublisher();
  await waitReleaseStatus(h, rbRel.id, 'rolled_back', 25_000);

  {
    const { release } = await h.getRelease(rbRel.id);
    report.eq('发布器重启接手未完成回退 -> rolled_back', release.status, 'rolled_back');
    report.eq('回退接手后 p1 phase=rolled-back', release.proxies.p1!.phase, 'rolled-back');
    report.eq('p2 在途切换收尾后，回退也由重启后的发布器驱动完成',
      release.proxies.p2!.phase, 'rolled-back');
    report.eq('p3 从未被该发布触及，保持 waiting', release.proxies.p3!.phase, 'waiting');

    const proxies = await h.listProxies();
    for (const pid of ['p1', 'p2']) {
      const p = proxies.find((x) => x.proxyId === pid)!;
      report.eq(`回退接手后 ${pid} 实际版本恢复为 R4 基线 v4`, p.applied?.targetVersion, 'v4');
    }
    const r = await h.proxyGet('p2', '/alpha');
    report.eq('回退接手后 p2 恢复 R4 映射 /alpha -> alpha', r.headers.get('x-cache-asset'), 'alpha');
    report.eq('回退接手后 p2 /alpha 内容仍为 ALPHA-R1（上游边界尚未发生）', await r.text(), ALPHA_R1);
  }
}

async function waitForProxiesOnline(h: Harness, pid: string, target: string): Promise<void> {
  await waitFor(
    async () => {
      const proxies = await h.listProxies();
      const p = proxies.find((x) => x.proxyId === pid);
      return Boolean(p?.online && p.applied?.targetVersion === target);
    },
    { timeoutMs: 8_000, intervalMs: 40, label: `${pid} 重新上线并上报 ${target}` },
  );
}
