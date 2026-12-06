import { report } from '../assert.ts';
import { Harness, sleep, waitReleaseStatus } from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import type { ReleaseSpec, RouteSpec } from '../../src/shared/types.ts';

const IMM_R1 = 'IMM-R1';
const IMM_R2 = 'IMM-R2-AFTER-UPDATE';
const IMM2_R1 = 'IMM2-R1';
const IMM2_R2 = 'IMM2-R2-AFTER-UPDATE';
const RACE_R1 = 'RACE-R1-LATE';
const RACE_R2 = 'RACE-R2-BOUNDARY';
const X_R1 = 'X-R1';
const X_R2 = 'X-R2-AFTER-UPDATE';
const Y_R1 = 'Y-R1';
const PD_R1 = 'PD-R1';
const PD_R2 = 'PD-R2-AFTER-UPDATE';

const RACE_DELAY_MS = 1_500;

const routes: RouteSpec[] = [
  { path: '/imm', assetId: 'imm', ttlSeconds: 600 },
  { path: '/imm2', assetId: 'imm2', ttlSeconds: 600 },
  { path: '/race', assetId: 'race', ttlSeconds: 600 },
  { path: '/alias-imm', assetId: 'imm', ttlSeconds: 600 },
  { path: '/swap', assetId: 'x', ttlSeconds: 600 },
  { path: '/pd', assetId: 'pd', ttlSeconds: 600 },
];

const setupSpec: ReleaseSpec = {
  name: 'R0 即时失效 / 路径复用 / 回退兼容',
  targetVersion: 'v-imm',
  routes,
  batches: [['p1', 'p2', 'p3']],
};

const swapSpec: ReleaseSpec = {
  name: 'R1 把 /swap 改指 y',
  targetVersion: 'v-swap',
  routes: routes.map((r) => (r.path === '/swap' ? { ...r, assetId: 'y' } : { ...r })),
  batches: [['p1', 'p2', 'p3']],
};

/**
 * 第四组：即时失效语义。
 * 验证上游更新后确认失效时：
 * - 在线代理无需等下一轮轮询即可让新请求使用边界之后的回源；
 * - 确认不等停机代理恢复、不等旧回源结束；
 * - 旧回源可完成原请求，但新请求不共用它，晚到结果不写入新缓存；
 * - 发布器停机时重启代理、或回退到旧路由，都不返回已失效副本；
 * - 有效副本在路径复用/重启后仍命中。
 */
export async function runImmediateInvalidationSuite(h: Harness): Promise<void> {
  report.group('第四组：即时失效 / 在途回源隔离 / 停机重启 / 旧路由回退');

  // ---- 上游素材与统一路由 ----
  await h.upstreamUpdate('imm', { content: IMM_R1 });
  await h.upstreamUpdate('imm2', { content: IMM2_R1 });
  await h.upstreamUpdate('race', { content: RACE_R1, delayMs: RACE_DELAY_MS });
  await h.upstreamUpdate('pd', { content: PD_R1 });
  await h.upstreamUpdate('x', { content: X_R1 });
  await h.upstreamUpdate('y', { content: Y_R1 });

  const setup = await h.createRelease(setupSpec);
  await waitReleaseStatus(h, setup.id, 'completed', 20_000);

  // ---- 预热：p1/p3 持有 imm 副本，p1 持有 x/pd 副本，p2 持有 imm2 副本 ----
  {
    const m = await h.proxyGet('p1', '/imm');
    report.eq('预热 p1 /imm 为 MISS', m.headers.get('x-cache-status'), 'MISS');
    report.eq('预热 p1 /imm 内容 IMM-R1', await m.text(), IMM_R1);
    const m3 = await h.proxyGet('p3', '/imm');
    report.eq('预热 p3 /imm 内容 IMM-R1', await m3.text(), IMM_R1);
    const sx = await h.proxyGet('p1', '/swap');
    report.eq('预热 p1 /swap 指向 x（rev1）', sx.headers.get('x-cache-revision'), '1');
    report.eq('预热 p1 /swap 内容 X-R1', await sx.text(), X_R1);
    const pd = await h.proxyGet('p1', '/pd');
    report.eq('预热 p1 /pd 内容 PD-R1', await pd.text(), PD_R1);
    const m2 = await h.proxyGet('p2', '/imm2');
    report.eq('预热 p2 /imm2 内容 IMM2-R1', await m2.text(), IMM2_R1);
  }

  // x 在上游更新后被确认失效；稍后回退到仍映射 /swap -> x 的旧路由时不得再返回 X-R1。
  {
    await h.upstreamUpdate('x', { content: X_R2 });
    const invX = await h.invalidateWithPush('x', 'swap-old-route-boundary');
    report.ok('x 失效确认即时推送到在线代理',
      ['p1', 'p2', 'p3'].every((p) => invX.push.pushed.includes(p)),
      JSON.stringify(invX.push));
    const st = await h.proxyStatus('p1');
    report.eq('p1 失效水位追上 x 边界', st.invalidations.x, invX.invalidation.epoch);
    report.ok('p1 的 X-R1 旧副本已被清除',
      !(st.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === 'x'));
  }

  // ============ 1. 在线代理即时生效：不需要下一轮轮询 ============
  // 把 p1 的轮询间隔拉长到 3s；失效仍必须经由推送立即生效。
  await h.restartProxy('p1', { pollMs: 3_000, applyDelayMs: 0 });
  await h.waitProxyRegistered('p1');
  {
    const warm = await h.proxyGet('p1', '/imm');
    report.eq('p1 大轮询间隔下仍命中重启前的 IMM-R1 缓存', warm.headers.get('x-cache-status'), 'HIT');

    await h.upstreamUpdate('imm', { content: IMM_R2 });
    const t0 = Date.now();
    const inv = await h.invalidateWithPush('imm', 'immediate-push');
    const elapsed = Date.now() - t0;
    report.ok(`失效确认在远小于轮询间隔内返回（${elapsed}ms < 1500ms，poll=3000ms）`, elapsed < 1_500, `elapsed=${elapsed}ms`);
    report.ok('在线代理 p1/p3 在确认返回前已收到推送', inv.push.pushed.includes('p1') && inv.push.pushed.includes('p3'),
      JSON.stringify(inv.push));

    const st = await h.proxyStatus('p1');
    report.eq('p1 失效水位立即可见（无需等下一轮轮询）', st.invalidations.imm, inv.invalidation.epoch);
    report.ok('p1 的 IMM-R1 旧副本已被清除',
      !(st.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === 'imm'));

    const miss = await h.proxyGet('p1', '/imm');
    report.eq('边界后 p1 首个请求 MISS', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('边界后 p1 返回 IMM-R2 正文', await miss.text(), IMM_R2);
    report.eq('边界后回源版本 revision=2', miss.headers.get('x-cache-revision'), '2');

    const hit = await h.proxyGet('p1', '/imm');
    report.eq('p1 随后命中新副本 HIT', hit.headers.get('x-cache-status'), 'HIT');
    report.eq('HIT 正文仍为 IMM-R2', await hit.text(), IMM_R2);

    const alias = await h.proxyGet('p1', '/alias-imm');
    report.eq('路径复用 /alias-imm 命中同一素材 HIT', alias.headers.get('x-cache-status'), 'HIT');
    report.eq('/alias-imm 命中的是边界后的 IMM-R2', await alias.text(), IMM_R2);
    report.eq('/alias-imm 版本 revision=2', alias.headers.get('x-cache-revision'), '2');

    // 让 p3 也回源一次，持有边界之后的 IMM-R2 有效副本，供后续重启 HIT 验证。
    const p3imm = await h.proxyGet('p3', '/imm');
    report.eq('边界后 p3 首个请求同样 MISS', p3imm.headers.get('x-cache-status'), 'MISS');
    report.eq('p3 拿到边界后的 IMM-R2', await p3imm.text(), IMM_R2);
  }

  // ============ 2. 确认不等停机代理恢复 ============
  {
    await h.stopProxy('p2');
    report.true('p2 已停机', !h.isProxyRunning('p2'));
    await h.upstreamUpdate('imm2', { content: IMM2_R2 });
    const t0 = Date.now();
    const inv2 = await h.invalidateWithPush('imm2', 'down-proxy-boundary');
    const elapsed = Date.now() - t0;
    report.ok(`停机代理不阻塞失效确认（${elapsed}ms < 1000ms）`, elapsed < 1_000, `elapsed=${elapsed}ms`);
    report.ok('停机代理 p2 被记为未推送（在线代理照常推送）',
      !inv2.push.pushed.includes('p2') && inv2.push.pushed.includes('p1') && inv2.push.pushed.includes('p3'),
      JSON.stringify(inv2.push));

    await h.startProxy('p2');
    await h.waitProxyRegistered('p2');
    const st = await h.proxyStatus('p2');
    report.eq('p2 重启后首次对账已追上 imm2 边界', st.invalidations.imm2, inv2.invalidation.epoch);
    report.ok('p2 重启后 IMM2-R1 旧副本已被清除',
      !(st.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === 'imm2'));
    const miss = await h.proxyGet('p2', '/imm2');
    report.eq('p2 重启后 /imm2 必须 MISS', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('p2 返回边界后的 IMM2-R2，而非旧 IMM2-R1', await miss.text(), IMM2_R2);
    report.eq('p2 回源版本 revision=2', miss.headers.get('x-cache-revision'), '2');
  }

  // ============ 3. 在途旧回源隔离：确认不等旧回源，新请求不共用，晚到不落盘 ============
  {
    // 触发一个 1.5s 慢回源；它捕获的是当前的 RACE-R1 对象。
    const oldRequest = h.proxyGet('p3', '/race');
    await sleep(200); // 让慢回源确实已在途

    // 上游更新为新内容并去掉延迟；随后确认失效。
    await h.upstreamUpdate('race', { content: RACE_R2, delayMs: 0 });
    const t0 = Date.now();
    const invRace = await h.invalidateWithPush('race', 'in-flight-boundary');
    const confirmElapsed = Date.now() - t0;
    report.ok(`确认不等在途旧回源结束（${confirmElapsed}ms 远小于 ${RACE_DELAY_MS}ms）`,
      confirmElapsed < 1_000, `elapsed=${confirmElapsed}ms`);
    report.ok('p3 收到边界推送', invRace.push.pushed.includes('p3'), JSON.stringify(invRace.push));

    // 新请求不得共用旧回源：旧回源仍在睡，新请求应在很短时间内完成并拿到边界后的 R2。
    const newStart = Date.now();
    const freshRequest = await h.proxyGet('p3', '/race');
    const freshElapsed = Date.now() - newStart;
    report.eq('边界后新请求 MISS（另起回源）', freshRequest.headers.get('x-cache-status'), 'MISS');
    report.eq('新请求拿到边界后的 RACE-R2', await freshRequest.text(), RACE_R2);
    report.eq('新请求版本 revision=2', freshRequest.headers.get('x-cache-revision'), '2');
    report.ok(`新请求未共用仍在途的旧回源（${freshElapsed}ms < 1000ms）`,
      freshElapsed < 1_000, `elapsed=${freshElapsed}ms`);

    const stAfterNew = await h.proxyStatus('p3');
    const entryAfterNew = (stAfterNew.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'race')!;
    report.eq('新缓存登记为边界后的 revision=2', entryAfterNew?.revision, 2);
    const newFetchedAt = entryAfterNew?.fetchedAt;

    // 旧回源仍可完成原请求，并如实地返回它当时抓到的旧正文。
    const old = await oldRequest;
    report.eq('旧回源原请求仍正常完成', old.status, 200);
    report.eq('旧回源返回它当时抓到的 RACE-R1 正文', await old.text(), RACE_R1);
    report.eq('旧回源版本头仍为 revision=1（晚到的旧结果）', old.headers.get('x-cache-revision'), '1');

    // 晚到结果不得写入新缓存：缓存条目/newFetchedAt 不被旧回源覆盖。
    const stAfterOld = await h.proxyStatus('p3');
    const entryAfterOld = (stAfterOld.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'race')!;
    report.eq('晚到旧结果未改写缓存版本（仍 revision=2）', entryAfterOld?.revision, 2);
    report.eq('晚到旧结果未改写缓存 fetchedAt（仍是新请求写入的那一份）', entryAfterOld?.fetchedAt, newFetchedAt);

    const later = await h.proxyGet('p3', '/race');
    report.eq('旧回源结束后再次读取 HIT', later.headers.get('x-cache-status'), 'HIT');
    report.eq('后续 HIT 仍是 RACE-R2', await later.text(), RACE_R2);
    report.eq('后续 HIT 版本 revision=2', later.headers.get('x-cache-revision'), '2');
  }

  // ============ 4. 有效副本跨重启仍命中 ============
  {
    // p3 在此前已回源并持有边界后的 IMM-R2 有效副本。
    const before = await h.proxyStatus('p3');
    const entryBefore = (before.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'imm')!;
    report.eq('重启前 p3 的 imm 缓存为 revision=2', entryBefore.revision, 2);

    await h.stopProxy('p3');
    await h.startProxy('p3', { pollMs: 40, applyDelayMs: 0 });
    await h.waitProxyRegistered('p3');
    const st = await h.proxyStatus('p3');
    report.eq('p3 重启后仍应用生效配置 v-imm',
      (st.config as { targetVersion?: string }).targetVersion, 'v-imm');
    const entryAfter = (st.cacheEntries as Array<{ assetId: string; revision: number; fetchedAt: number }>)
      .find((e) => e.assetId === 'imm');
    report.eq('p3 重启后有效副本仍在磁盘上（revision=2）', entryAfter?.revision, 2);
    report.eq('p3 重启后 fetchedAt 不变（同一份缓存）', entryAfter?.fetchedAt, entryBefore.fetchedAt);
    const hit = await h.proxyGet('p3', '/imm');
    report.eq('p3 重启后 /imm 直接 HIT 有效副本', hit.headers.get('x-cache-status'), 'HIT');
    report.eq('p3 重启后命中边界后的 IMM-R2', await hit.text(), IMM_R2);
    const alias = await h.proxyGet('p3', '/alias-imm');
    report.eq('重启后路径复用 /alias-imm 仍 HIT', alias.headers.get('x-cache-status'), 'HIT');
    report.eq('重启后复用正文 IMM-R2', await alias.text(), IMM_R2);
  }

  // ============ 5. 发布器停机时重启代理：不返回已失效副本 ============
  {
    await h.upstreamUpdate('pd', { content: PD_R2 });
    const invPd = await h.invalidateWithPush('pd', 'publisher-down-boundary');
    report.ok('pd 失效已推送到在线 p1', invPd.push.pushed.includes('p1'), JSON.stringify(invPd.push));
    const st = await h.proxyStatus('p1');
    report.ok('p1 的 PD-R1 旧副本已被清除',
      !(st.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === 'pd'));

    await h.stopPublisher();
    await h.restartProxy('p1', { pollMs: 3_000, applyDelayMs: 0 });
    report.true('发布器停机状态下 p1 已重启并接流量', h.isProxyRunning('p1'));

    const pd = await h.proxyGet('p1', '/pd');
    report.eq('发布器停机重启后 /pd 不能返回旧副本 -> MISS', pd.headers.get('x-cache-status'), 'MISS');
    report.eq('p1 按磁盘生效配置回源到上游并拿到 PD-R2', await pd.text(), PD_R2);
    report.eq('PD-R2 版本 revision=2', pd.headers.get('x-cache-revision'), '2');
    report.eq('p1 接入配置仍为生效中的 v-imm', pd.headers.get('x-config-version')?.includes('v-imm'), true);

    const hit = await h.proxyGet('p1', '/imm');
    report.eq('发布器停机重启后有效期内的 IMM-R2 仍 HIT', hit.headers.get('x-cache-status'), 'HIT');
    report.eq('HIT 正文 IMM-R2', await hit.text(), IMM_R2);

    await h.startPublisher();
    await waitFor(
      async () => (await h.listProxies()).some((p) => p.proxyId === 'p1'),
      { timeoutMs: 10_000, intervalMs: 30, label: '发布器重启后重新收到 p1 心跳' },
    );
  }

  // ============ 6. 回退到旧路由：不得返回已失效副本 ============
  {
    // 先把 p1 轮询调回 40ms，R1 的切换能快速完成。
    await h.restartProxy('p1', { pollMs: 40, applyDelayMs: 0 });
    await h.waitProxyRegistered('p1');

    const swap = await h.createRelease(swapSpec);
    await waitReleaseStatus(h, swap.id, 'completed', 20_000);
    const onY = await h.proxyGet('p1', '/swap');
    report.eq('R1 生效后 /swap 指向 y', onY.headers.get('x-cache-asset'), 'y');
    report.eq('R1 生效后 /swap 正文 Y-R1', await onY.text(), Y_R1);

    await h.releaseAction(swap.id, 'rollback');
    await waitReleaseStatus(h, swap.id, 'rolled_back', 20_000);

    const back = await h.proxyGet('p1', '/swap');
    report.eq('回退到旧路由后 /swap 重新指向 x', back.headers.get('x-cache-asset'), 'x');
    report.eq('回退后不能返回已失效的 X-R1 -> MISS', back.headers.get('x-cache-status'), 'MISS');
    report.eq('回退后取得边界之后的 X-R2 正文', await back.text(), X_R2);
    report.eq('回退后正文版本 revision=2（非失效前的 1）', back.headers.get('x-cache-revision'), '2');

    const again = await h.proxyGet('p1', '/swap');
    report.eq('回退后旧路由重新缓存新副本 HIT', again.headers.get('x-cache-status'), 'HIT');
    report.eq('再次命中 X-R2', await again.text(), X_R2);

    const p3 = await h.proxyGet('p3', '/swap');
    report.eq('p3 回退后同样不返回 X-R1', p3.headers.get('x-cache-status'), 'MISS');
    report.eq('p3 回退后拿到 X-R2', await p3.text(), X_R2);
  }

  await sleep(50);
}
