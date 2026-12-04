import { report } from '../assert.ts';
import { Harness, sleep, waitReleaseStatus } from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import type { ReleaseSpec } from '../../src/shared/types.ts';

const ALPHA_R1 = 'ALPHA-R1-BODY';
const ALPHA_R2 = 'ALPHA-R2-AFTER-UPDATE';
const ALPHA_R3 = 'ALPHA-R3-AFTER-SECOND-UPDATE';
const BETA_R1 = 'BETA-R1-BODY';

const r5Spec: ReleaseSpec = {
  name: 'R5 切换路径与素材关系',
  targetVersion: 'v5',
  routes: [
    { path: '/alpha', assetId: 'beta', ttlSeconds: 600 },
    { path: '/beta', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/alpha-alias', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/delta', assetId: 'delta', ttlSeconds: 600 },
  ],
  batches: [['p1', 'p2', 'p3']],
};

const r6Spec: ReleaseSpec = {
  name: 'R6 TTL=1s 规则验证（仅 p1 批次）',
  targetVersion: 'v6-ttl',
  routes: [
    { path: '/alpha', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/beta', assetId: 'beta', ttlSeconds: 600 },
    { path: '/alpha-alias', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/delta', assetId: 'delta', ttlSeconds: 600 },
    { path: '/ttl-beta', assetId: 'beta', ttlSeconds: 1 },
  ],
  batches: [['p1']],
};

export async function runInvalidationSuite(h: Harness): Promise<void> {
  report.group('第三组：缓存失效边界 / 重启持久化 / 发布回退兼容 / TTL');

  // ---- 预热：三台代理都持有 alpha r1 缓存，且每次读取状态可观测 ----
  for (const pid of ['p1', 'p2', 'p3']) {
    const r = await h.proxyGet(pid, '/alpha');
    report.eq(`预热 ${pid} /alpha 返回 r1`, await r.text(), ALPHA_R1);
    report.eq(`预热 ${pid} 响应带缓存状态`, ['HIT', 'MISS'].includes(r.headers.get('x-cache-status') ?? ''), true);
    const alias = await h.proxyGet(pid, '/alpha-alias');
    report.eq(`预热 ${pid} /alpha-alias 共享 alpha`, alias.headers.get('x-cache-asset'), 'alpha');
  }

  // ============ 1. 代理停机期间确认失效，发布器照常完成 ============
  await h.stopProxy('p2');
  report.true('p2 已停机', !h.isProxyRunning('p2'));

  await h.upstreamUpdate('alpha', { content: ALPHA_R2 }); // 上游先更新到 r2
  const inv1 = await h.invalidate('alpha', 'e2e-first-boundary');
  report.true('失效确认返回全局递增 epoch', inv1.epoch >= 1, `epoch=${inv1.epoch}`);
  const invs = await h.listInvalidations();
  report.true('失效记录已持久化在发布器', invs.some((r) => r.assetId === 'alpha' && r.epoch === inv1.epoch));

  await waitFor(
    async () => (await h.listProxies()).find((p) => p.proxyId === 'p2')?.online === false,
    { timeoutMs: 6_000, intervalMs: 100, label: 'p2 在发布器视角变为离线' },
  );
  report.ok('有代理停机时，按素材确认失效仍成功完成', true);

  // ---- 停机代理重启：首同步先吃失效边界再放流量，旧缓存被清除 ----
  await h.startProxy('p2');
  const st2 = await h.proxyStatus('p2');
  report.eq('p2 重启后失效水位已到本次边界', st2.invalidations.alpha, inv1.epoch);
  report.ok('p2 重启后 alpha 旧缓存（r1）已按边界清除',
    !(st2.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === 'alpha'));

  {
    const miss = await h.proxyGet('p2', '/alpha');
    report.eq('边界后 p2 首个请求必须回源 MISS', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('p2 回源拿到失效之后的 r2 内容', await miss.text(), ALPHA_R2);
    report.eq('p2 回源版本头 revision=2（边界之后）', miss.headers.get('x-cache-revision'), '2');
    const hit = await h.proxyGet('p2', '/alpha');
    report.eq('p2 再次读取命中 r2 缓存', hit.headers.get('x-cache-status'), 'HIT');
    report.eq('p2 HIT 内容为 r2', await hit.text(), ALPHA_R2);
  }

  // ---- 运行中的 p1/p3 对账到边界后同样强制回源 ----
  for (const pid of ['p1', 'p3']) {
    await waitFor(
      async () => ((await h.proxyStatus(pid)).invalidations.alpha ?? 0) >= inv1.epoch,
      { timeoutMs: 6_000, intervalMs: 40, label: `${pid} 同步失效 epoch ${inv1.epoch}` },
    );
    const miss = await h.proxyGet(pid, '/alpha');
    report.eq(`${pid} 边界后 /alpha 为 MISS`, miss.headers.get('x-cache-status'), 'MISS');
    report.eq(`${pid} 边界后回源内容为 r2`, await miss.text(), ALPHA_R2);
    report.eq(`${pid} 回源 revision=2`, miss.headers.get('x-cache-revision'), '2');
    const hit = await h.proxyGet(pid, '/alpha');
    report.eq(`${pid} 再次读取 HIT r2`, hit.headers.get('x-cache-status'), 'HIT');
    report.eq(`${pid} HIT 内容 r2`, await hit.text(), ALPHA_R2);
  }

  // ============ 2. 代理重启：有效期内且未再失效的缓存继续命中 ============
  {
    const before = await h.proxyStatus('p1');
    const entryBefore = (before.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'alpha')!;
    report.eq('p1 重启前 alpha 缓存为 r2', entryBefore.revision, 2);

    await h.stopProxy('p1');
    await h.startProxy('p1');
    const after = await h.proxyStatus('p1');
    const entryAfter = (after.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'alpha');
    report.eq('p1 重启后 r2 缓存条目持久存在', entryAfter?.revision, 2);
    report.eq('p1 重启后 fetchedAt 不变（同一份缓存）', entryAfter?.fetchedAt, entryBefore.fetchedAt);

    const r = await h.proxyGet('p1', '/alpha');
    report.eq('p1 重启后按当前 TTL 规则继续 HIT', r.headers.get('x-cache-status'), 'HIT');
    report.eq('p1 重启后命中的是边界后的 r2', await r.text(), ALPHA_R2);
  }

  // ============ 3. 继续发布 R5、再回退：边界与缓存复用都不被破坏 ============
  const r5 = await h.createRelease(r5Spec);
  await waitReleaseStatus(h, r5.id, 'completed', 15_000);
  {
    const swapped = await h.proxyGet('p1', '/alpha');
    report.eq('R5 后 /alpha 指向 beta 素材', swapped.headers.get('x-cache-asset'), 'beta');
    report.eq('R5 后 /alpha 内容为 BETA-R1（缓存或回源均可）', await swapped.text(), BETA_R1);
    report.ok('R5 切换后读取状态可观测',
      ['HIT', 'MISS'].includes(swapped.headers.get('x-cache-status') ?? ''));

    const reused = await h.proxyGet('p1', '/beta');
    report.eq('R5 后 /beta 指向 alpha 并复用 r2 缓存 HIT', reused.headers.get('x-cache-status'), 'HIT');
    report.eq('跨路径复用的 alpha 缓存仍是失效边界后的 r2', await reused.text(), ALPHA_R2);
    report.eq('复用缓存 revision=2', reused.headers.get('x-cache-revision'), '2');
  }

  await h.releaseAction(r5.id, 'rollback');
  await waitReleaseStatus(h, r5.id, 'rolled_back', 15_000);
  {
    const p1 = await h.proxyGet('p1', '/alpha');
    report.eq('R5 回退后 p1 /alpha 恢复 alpha 映射', p1.headers.get('x-cache-asset'), 'alpha');
    report.eq('回退后 r2 缓存仍在有效期 -> HIT', p1.headers.get('x-cache-status'), 'HIT');
    report.eq('回退后内容仍是边界后的 r2', await p1.text(), ALPHA_R2);

    const p2 = await h.proxyGet('p2', '/alpha');
    report.eq('R5 回退后 p2 同样 HIT r2', p2.headers.get('x-cache-status'), 'HIT');
    report.eq('p2 内容 r2', await p2.text(), ALPHA_R2);
  }

  // ============ 4. 第二次失效：停机代理重启后同样遵守新边界 ============
  await h.stopProxy('p3');
  await h.upstreamUpdate('alpha', { content: ALPHA_R3 });
  const inv2 = await h.invalidate('alpha', 'e2e-second-boundary');
  report.true('第二次失效 epoch 严格递增', inv2.epoch > inv1.epoch, `${inv1.epoch} -> ${inv2.epoch}`);

  await h.startProxy('p3');
  const st3 = await h.proxyStatus('p3');
  report.eq('p3 重启后水位到达第二次边界', st3.invalidations.alpha, inv2.epoch);
  report.ok('p3 的 r2 缓存被第二次边界清除',
    !(st3.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === 'alpha'));
  {
    const miss = await h.proxyGet('p3', '/alpha');
    report.eq('p3 跨第二次边界回源 MISS', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('p3 拿到最新 r3 内容', await miss.text(), ALPHA_R3);
    report.eq('p3 revision=3', miss.headers.get('x-cache-revision'), '3');
    const hit = await h.proxyGet('p3', '/alpha');
    report.eq('p3 随后 HIT r3', hit.headers.get('x-cache-status'), 'HIT');
  }
  for (const pid of ['p1', 'p2']) {
    await waitFor(
      async () => ((await h.proxyStatus(pid)).invalidations.alpha ?? 0) >= inv2.epoch,
      { timeoutMs: 6_000, intervalMs: 40, label: `${pid} 同步第二次失效` },
    );
    const miss = await h.proxyGet(pid, '/alpha');
    report.eq(`${pid} 第二次边界后 MISS 并取得 r3`,
      miss.headers.get('x-cache-status') === 'MISS' && (await miss.text()) === ALPHA_R3, true);
    const hit = await h.proxyGet(pid, '/alpha');
    report.eq(`${pid} 随后 HIT r3`, hit.headers.get('x-cache-status'), 'HIT');
  }

  // ============ 5. TTL 由路径配置决定：1 秒到期后重新回源 ============
  await sleep(1_200); // 让 beta 旧缓存相对 ttl=1s 必然过期
  const r6 = await h.createRelease(r6Spec);
  await waitReleaseStatus(h, r6.id, 'completed', 12_000);
  {
    const t1 = await h.proxyGet('p1', '/ttl-beta');
    report.eq('TTL=1s 路径首次读取（已过期/缺失）回源 MISS', t1.headers.get('x-cache-status'), 'MISS');
    report.eq('TTL 路径内容为 BETA-R1', await t1.text(), BETA_R1);

    const t2 = await h.proxyGet('p1', '/ttl-beta');
    report.eq('TTL 窗口内第二次读取 HIT', t2.headers.get('x-cache-status'), 'HIT');

    await sleep(1_150);
    const t3 = await h.proxyGet('p1', '/ttl-beta');
    report.eq('超过 TTL 后第三次读取重新回源 MISS', t3.headers.get('x-cache-status'), 'MISS');

    const reads = (await h.proxyReads('p1', 100)).filter((r) => r.path === '/ttl-beta').reverse();
    report.eq('读取台账完整记录 MISS -> HIT -> MISS（每次读取都可分辨）',
      reads.map((r) => r.cache), ['MISS', 'HIT', 'MISS']);
  }

  // ============ 6. 配置切换不等待在途回源：请求按接入时配置收尾 ============
  await h.upstreamUpdate('flight-a', { content: 'FLIGHT-A-BODY', delayMs: 1_000 });
  await h.upstreamUpdate('flight-b', { content: 'FLIGHT-B-BODY' });
  const r7 = await h.createRelease({
    name: 'R7 在途切换演练 A',
    targetVersion: 'v7-flight-a',
    routes: [{ path: '/flight', assetId: 'flight-a', ttlSeconds: 300 }],
    batches: [['p1']],
  });
  await waitReleaseStatus(h, r7.id, 'completed', 12_000);

  // 发出一个需要 1s 慢回源的请求但不等待；它在接入时拿到 R7 配置快照。
  const inFlightRequest = h.proxyGet('p1', '/flight');
  await sleep(250); // 确保请求已进入代理并发起慢回源

  // 在该请求回源期间发布 R8，把同一路径切到 flight-b。
  const r8 = await h.createRelease({
    name: 'R8 在途切换演练 B',
    targetVersion: 'v8-flight-b',
    routes: [{ path: '/flight', assetId: 'flight-b', ttlSeconds: 300 }],
    batches: [['p1']],
  });
  await waitReleaseStatus(h, r8.id, 'completed', 12_000);

  const inFlight = await inFlightRequest;
  report.eq('在途请求仍按接入时的 R7 配置返回 flight-a 内容', await inFlight.text(), 'FLIGHT-A-BODY');
  report.true('在途响应头记录的接入配置版本属于 R7（而非切换后的 R8）',
    (inFlight.headers.get('x-config-version') ?? '').includes(r7.id),
    inFlight.headers.get('x-config-version') ?? '');
  report.eq('在途响应素材为 flight-a', inFlight.headers.get('x-cache-asset'), 'flight-a');
  report.eq('在途慢回源被如实标记为 MISS', inFlight.headers.get('x-cache-status'), 'MISS');

  const afterSwitch = await h.proxyGet('p1', '/flight');
  report.eq('切换完成后的新请求按 R8 配置 -> flight-b',
    afterSwitch.headers.get('x-cache-asset'), 'flight-b');
  report.eq('新请求内容为 FLIGHT-B-BODY', await afterSwitch.text(), 'FLIGHT-B-BODY');
  const stP1 = await h.proxyStatus('p1');
  report.eq('代理状态显示 p1 当前生效 target=v8-flight-b',
    (stP1.config as { targetVersion?: string }).targetVersion, 'v8-flight-b');
}
