import { report } from '../assert.ts';
import {
  Harness,
  sleep,
  waitProxyPhase,
  waitReleaseStatus,
} from '../harness.ts';
import type { ReleaseSpec } from '../../src/shared/types.ts';

const ALPHA_R1 = 'ALPHA-R1-BODY';
const BETA_R1 = 'BETA-R1-BODY';
const GAMMA_R1 = 'GAMMA-R1-BODY';
const DELTA_BODY = 'DELTA-BODY';

const r1Spec: ReleaseSpec = {
  name: 'R1 初始路由',
  targetVersion: 'v1',
  routes: [
    { path: '/alpha', assetId: 'alpha', ttlSeconds: 300 },
    { path: '/beta', assetId: 'beta', ttlSeconds: 300 },
    { path: '/alpha-alias', assetId: 'alpha', ttlSeconds: 300 },
    { path: '/delta', assetId: 'delta', ttlSeconds: 300 },
  ],
  batches: [['p1'], ['p2', 'p3']],
};

const r2Spec: ReleaseSpec = {
  name: 'R2 同路径切换素材',
  targetVersion: 'v2',
  routes: [
    { path: '/alpha', assetId: 'beta', ttlSeconds: 300 },
    { path: '/beta', assetId: 'alpha', ttlSeconds: 300 },
    { path: '/alpha-alias', assetId: 'alpha', ttlSeconds: 300 },
    { path: '/delta', assetId: 'delta', ttlSeconds: 300 },
  ],
  batches: [['p1'], ['p2'], ['p3']],
};

const r3Spec: ReleaseSpec = {
  name: 'R3 被中途回退',
  targetVersion: 'v3',
  routes: [
    { path: '/alpha', assetId: 'gamma', ttlSeconds: 300 },
    { path: '/beta', assetId: 'gamma', ttlSeconds: 300 },
    { path: '/alpha-alias', assetId: 'beta', ttlSeconds: 300 },
    { path: '/delta', assetId: 'delta', ttlSeconds: 300 },
  ],
  batches: [['p1'], ['p2'], ['p3']],
};

export async function runBatchSuite(h: Harness): Promise<void> {
  report.group('第一组：分批切版 / 批次闸门 / 暂停继续 / 回退');

  // ---- 准备模拟上游素材（含一个带延迟的素材）----
  await h.upstreamUpdate('alpha', { content: ALPHA_R1 });
  await h.upstreamUpdate('beta', { content: BETA_R1 });
  await h.upstreamUpdate('gamma', { content: GAMMA_R1 });
  await h.upstreamUpdate('delta', { content: DELTA_BODY, delayMs: 350 });
  const assetsResp = await fetch(`${h.upstreamUrl}/__admin/assets`);
  const assetsJson = (await assetsResp.json()) as {
    assets: Array<{ id: string; revision: number; delayMs: number }>;
  };
  const assets = assetsJson.assets;
  report.eq('上游素材已就绪（revision=1）', assets.find((a) => a.id === 'alpha')?.revision, 1);
  report.eq('delta 配置了 350ms 延迟', assets.find((a) => a.id === 'delta')?.delayMs, 350);

  // 给 p1 一个启用延迟，制造“命令已下发但尚未生效”的确定性窗口。
  await h.restartProxy('p1', { applyDelayMs: 600, pollMs: 40 });

  // ============ 1. 分批发布 R1：批次闸门 ============
  const r1 = await h.createRelease(r1Spec);
  report.true('R1 创建成功', r1.id === 'rel-1', `实际 id=${r1.id}`);

  await waitProxyPhase(h, r1.id, 'p1', 'commanded', 8_000);
  {
    const { release } = await h.getRelease(r1.id);
    report.eq('闸门：第一批 p1 已收到命令', release.proxies.p1!.phase, 'commanded');
    report.eq('闸门：第二批 p2 仍在等待（未下发目标配置）', release.proxies.p2!.phase, 'waiting');
    report.eq('闸门：第二批 p3 仍在等待', release.proxies.p3!.phase, 'waiting');
  }
  {
    // p2 尚未轮到，其生效配置仍是初始空配置 -> 路径 404，证明闸门按批放行。
    const r = await h.proxyGet('p2', '/alpha');
    report.eq('未放行代理上路径不可用（404 + X-Cache: NONE）', r.status, 404);
    report.eq('响应头标明无缓存状态', r.headers.get('x-cache-status'), 'NONE');
  }

  await waitReleaseStatus(h, r1.id, 'completed', 20_000);
  {
    const { release } = await h.getRelease(r1.id);
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`R1 完成后 ${pid} 实际启用 v1`, release.proxies[pid]!.phase, 'applied');
    }
    const proxies = await h.listProxies();
    for (const pid of ['p1', 'p2', 'p3']) {
      const p = proxies.find((x) => x.proxyId === pid)!;
      report.eq(`发布器视角 ${pid} 上报 targetVersion=v1`, p.applied?.targetVersion, 'v1');
      report.true(`${pid} 在线`, p.online);
    }
  }

  // ---- 读取可见性：MISS -> HIT，多路径共享同一素材缓存 ----
  {
    const miss = await h.proxyGet('p1', '/alpha');
    report.eq('p1 /alpha 首次读取回源 MISS', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('MISS 返回 alpha 内容', await miss.text(), ALPHA_R1);
    report.eq('MISS 响应带上游版本 revision=1', miss.headers.get('x-cache-revision'), '1');
    report.eq('MISS 响应标明素材 id', miss.headers.get('x-cache-asset'), 'alpha');
    report.true('响应头带接入时配置版本（含 rel-1/v1）',
      (miss.headers.get('x-config-version') ?? '').includes('rel-1')
      && (miss.headers.get('x-config-version') ?? '').includes('v1'),
      miss.headers.get('x-config-version') ?? '');

    const hit = await h.proxyGet('p1', '/alpha');
    report.eq('p1 /alpha 第二次读取命中 HIT', hit.headers.get('x-cache-status'), 'HIT');
    report.eq('HIT 内容一致', await hit.text(), ALPHA_R1);

    const alias = await h.proxyGet('p1', '/alpha-alias');
    report.eq('另一路径 /alpha-alias 指向同一素材 -> 共享缓存 HIT', alias.headers.get('x-cache-status'), 'HIT');
    report.eq('别名路径命中的是 alpha 素材', alias.headers.get('x-cache-asset'), 'alpha');

    const betaMiss = await h.proxyGet('p1', '/beta');
    report.eq('p1 /beta 回源 MISS 且内容正确',
      betaMiss.headers.get('x-cache-status') === 'MISS' && (await betaMiss.text()) === BETA_R1, true);

    const reads = await h.proxyReads('p1', 50);
    const alphaReads = reads.filter((r) => r.path === '/alpha');
    report.true('读取台账同时记录了 MISS 与 HIT',
      alphaReads.some((r) => r.cache === 'MISS') && alphaReads.some((r) => r.cache === 'HIT'),
      JSON.stringify(alphaReads.map((r) => `${r.path}:${r.cache}`)));
  }
  for (const pid of ['p2', 'p3']) {
    const m = await h.proxyGet(pid, '/alpha');
    const h2 = await h.proxyGet(pid, '/alpha');
    report.eq(`${pid} 独立缓存：首次 MISS`, m.headers.get('x-cache-status'), 'MISS');
    report.eq(`${pid} 独立缓存：再次 HIT`, h2.headers.get('x-cache-status'), 'HIT');
    report.eq(`${pid} 内容正确`, await h2.text(), ALPHA_R1);
  }

  // ---- 模拟上游延迟真实作用于回源 ----
  {
    const t0 = Date.now();
    const r = await h.proxyGet('p1', '/delta');
    const elapsed = Date.now() - t0;
    report.eq('延迟素材首次读取为 MISS', r.headers.get('x-cache-status'), 'MISS');
    report.true(`回源等待了上游延迟（实测 ${elapsed}ms >= 250ms）`, elapsed >= 250, `elapsed=${elapsed}ms`);
    const t1 = Date.now();
    const hit = await h.proxyGet('p1', '/delta');
    const hitMs = Date.now() - t1;
    report.eq('延迟素材缓存后 HIT', hit.headers.get('x-cache-status'), 'HIT');
    report.true(`HIT 不再等待上游延迟（${hitMs}ms < 200ms）`, hitMs < 200, `hitMs=${hitMs}`);
  }

  // ============ 2. R2：暂停 -> 当前批收尾 -> 继续 -> 同路径切素材 ============
  await h.restartProxy('p2', { applyDelayMs: 900, pollMs: 40 });
  const r2 = await h.createRelease(r2Spec);
  await waitProxyPhase(h, r2.id, 'p1', 'applied', 10_000);
  await waitProxyPhase(h, r2.id, 'p2', 'commanded', 10_000); // p2 正在 900ms 启用延迟中
  const paused = await h.releaseAction(r2.id, 'pause');
  report.eq('暂停请求被接受且仍在运行（当前批收尾中）', paused.status, 'running');
  report.true('pauseRequested 标志已置位', paused.pauseRequested === true);

  await waitProxyPhase(h, r2.id, 'p2', 'applied', 12_000);
  await waitReleaseStatus(h, r2.id, 'paused', 12_000);
  {
    const { release } = await h.getRelease(r2.id);
    report.eq('暂停后 p2 已发出的切换照常收尾（applied v2）', release.proxies.p2!.phase, 'applied');
    report.eq('暂停在批次边界生效：p3 从未收到 R2 命令', release.proxies.p3!.phase, 'waiting');
    report.eq('发布单状态为 paused', release.status, 'paused');
  }
  {
    // p3 仍是 R1 配置：/alpha -> alpha（r1 缓存命中）。
    const r = await h.proxyGet('p3', '/alpha');
    report.eq('暂停期间未放行的 p3 仍按旧配置服务（素材 alpha）', r.headers.get('x-cache-asset'), 'alpha');
    report.eq('p3 旧内容仍是 ALPHA-R1', await r.text(), ALPHA_R1);

    // p1/p2 已切到 R2：/alpha 现在指向 beta。
    const p1 = await h.proxyGet('p1', '/alpha');
    report.eq('已收尾的 p1 按新配置 /alpha -> beta', p1.headers.get('x-cache-asset'), 'beta');
    report.eq('p1 /alpha 内容为 BETA-R1', await p1.text(), BETA_R1);

    const p2 = await h.proxyGet('p2', '/alpha');
    report.eq('已收尾的 p2 按新配置 /alpha -> beta（MISS 回源）', p2.headers.get('x-cache-asset'), 'beta');
    report.true('p2 切版后读取状态为 MISS 或 HIT（均可观测）',
      ['MISS', 'HIT'].includes(p2.headers.get('x-cache-status') ?? ''),
      p2.headers.get('x-cache-status') ?? '');
    report.eq('p2 /alpha 内容为 BETA-R1', await p2.text(), BETA_R1);
  }

  await h.releaseAction(r2.id, 'resume');
  await waitReleaseStatus(h, r2.id, 'completed', 20_000);
  {
    const { release } = await h.getRelease(r2.id);
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`继续后 ${pid} 最终 applied v2`, release.proxies[pid]!.phase, 'applied');
    }
    const p3a = await h.proxyGet('p3', '/alpha');
    report.eq('继续后 p3 的 /alpha 已切到 beta（同一路径换素材）', p3a.headers.get('x-cache-asset'), 'beta');
    report.eq('p3 /alpha 内容为 BETA-R1', await p3a.text(), BETA_R1);
    const p3b = await h.proxyGet('p3', '/beta');
    report.eq('p3 的 /beta 切到 alpha 且复用 alpha 缓存', p3b.headers.get('x-cache-asset'), 'alpha');
    report.eq('p3 /beta 内容为 ALPHA-R1', await p3b.text(), ALPHA_R1);
  }

  // ============ 3. R3：部分代理已切时回退，恢复各自基线 ============
  const r3 = await h.createRelease(r3Spec);
  await waitProxyPhase(h, r3.id, 'p1', 'applied', 12_000);
  await waitProxyPhase(h, r3.id, 'p2', 'commanded', 12_000);
  await h.releaseAction(r3.id, 'rollback');
  await waitReleaseStatus(h, r3.id, 'rolled_back', 25_000);

  const r2Detail = await h.getRelease(r2.id);
  const r3Detail = await h.getRelease(r3.id);
  {
    const rec = r3Detail.release;
    report.eq('R3 状态 rolled_back', rec.status, 'rolled_back');
    report.eq('p1 已回退到基线', rec.proxies.p1!.phase, 'rolled-back');
    report.eq('p2 在途切换收尾后也完成回退', rec.proxies.p2!.phase, 'rolled-back');
    report.eq('p3 从未被 R3 触及，保持 waiting（无需回退）', rec.proxies.p3!.phase, 'waiting');

    report.eq('p1 恢复的正是其 R2 生效配置版本（发布前基线）',
      rec.proxies.p1!.baseline?.configVersion,
      r2Detail.release.proxies.p1!.applyConfigVersion);
    report.eq('p2 恢复的正是其 R2 生效配置版本（各自发布前配置）',
      rec.proxies.p2!.baseline?.configVersion,
      r2Detail.release.proxies.p2!.applyConfigVersion);
    report.eq('p1 基线路由就是 R2 路由',
      JSON.stringify(rec.proxies.p1!.baseline?.routes),
      JSON.stringify(r2Spec.routes));
  }
  for (const pid of ['p1', 'p2', 'p3']) {
    const a = await h.proxyGet(pid, '/alpha');
    report.eq(`回退后 ${pid} /alpha 恢复 R2 映射 -> beta`, a.headers.get('x-cache-asset'), 'beta');
    report.eq(`回退后 ${pid} /alpha 内容为 BETA-R1`, await a.text(), BETA_R1);
    const b = await h.proxyGet(pid, '/beta');
    report.eq(`回退后 ${pid} /beta 恢复 R2 映射 -> alpha`, b.headers.get('x-cache-asset'), 'alpha');
    report.eq(`回退后 ${pid} /beta 内容为 ALPHA-R1`, await b.text(), ALPHA_R1);
  }
  {
    const proxies = await h.listProxies();
    for (const pid of ['p1', 'p2', 'p3']) {
      const p = proxies.find((x) => x.proxyId === pid)!;
      report.eq(`回退后发布器看到 ${pid} 实际版本仍是 v2（基线标签保留）`, p.applied?.targetVersion, 'v2');
    }
  }

  // ---- CLI 冒烟：维护者操作入口可读、可用 ----
  {
    const list = await h.runCli(['release-list', '--publisher', h.publisherUrl]);
    report.eq('CLI release-list 退出码 0', list.code, 0);
    report.true('CLI 输出包含 rel-1/rel-3 与状态',
      list.stdout.includes('rel-1') && list.stdout.includes('rel-3') && list.stdout.includes('rolled_back'),
      list.stdout.slice(0, 400));
    const proxiesCli = await h.runCli(['proxies', '--publisher', h.publisherUrl]);
    report.eq('CLI proxies 退出码 0', proxiesCli.code, 0);
    report.true('CLI 代理表包含 p1..p3 与实际版本 v2',
      ['p1', 'p2', 'p3'].every((p) => proxiesCli.stdout.includes(p)) && proxiesCli.stdout.includes('v2'),
      proxiesCli.stdout.slice(0, 600));
    const get = await h.runCli(['release-get', '--publisher', h.publisherUrl, '--id', r3.id]);
    report.eq('CLI release-get 退出码 0', get.code, 0);
    report.true('CLI release-get 展示回退事件与代理阶段',
      get.stdout.includes('rolled-back') && get.stdout.includes('rollback-commanded'),
      get.stdout.slice(0, 800));
  }

  await sleep(50);
}
