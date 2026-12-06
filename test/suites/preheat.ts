import { report } from '../assert.ts';
import {
  Harness,
  sleep,
  waitProxyPhase,
  waitReleaseStatus,
} from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import type { ReleaseSpec } from '../../src/shared/types.ts';

// 预热专用素材，避免与前三套件的 alpha/beta 互相干扰。
const W1 = 'PH-WARM-ONE';
const W2 = 'PH-WARM-TWO';
const SLOW = 'PH-SLOW-ORIGIN';
const NEWISH = 'PH-FRESHEN';

const phRoutes = (ttlSeconds: number): ReleaseSpec['routes'] => [
  { path: '/ph/w1', assetId: 'ph-w1', ttlSeconds },
  { path: '/ph/w2', assetId: 'ph-w2', ttlSeconds },
  { path: '/ph/slow', assetId: 'ph-slow', ttlSeconds },
];

/** 等到发布器视角下某代理的预热状态满足断言（或超时）。 */
async function waitPreheat(
  h: Harness,
  releaseId: string,
  proxyId: string,
  predicate: (st: NonNullable<Awaited<ReturnType<typeof h.getRelease>>['release']['proxies'][string]['preheatState']>) => boolean,
  label: string,
  timeoutMs = 15_000,
): Promise<void> {
  await waitFor(
    async () => {
      const { release } = await h.getRelease(releaseId);
      const st = release.proxies[proxyId]?.preheatState;
      return Boolean(st && predicate(st));
    },
    { timeoutMs, intervalMs: 40, label },
  );
}

export async function runPreheatSuite(h: Harness): Promise<void> {
  report.group('第四组：可选批次预热（闸门 / 慢回源 / 失效重备 / 重启续跑 / 暂停回退）');

  // ---- 准备上游：两个普通素材 + 一个 600ms 慢回源素材 + 一个供失效演练的全新素材 ----
  await h.upstreamUpdate('ph-w1', { content: W1 });
  await h.upstreamUpdate('ph-w2', { content: W2 });
  await h.upstreamUpdate('ph-slow', { content: SLOW, delayMs: 600 });
  await h.upstreamUpdate('ph-freshen', { content: NEWISH });
  await h.upstreamUpdate('ph-inv', { content: 'PH-INVALIDATE-R1', delayMs: 900 });
  // 供“代理重启续跑”与“预热期间暂停”使用的全新慢素材，保证预热窗口足够长、可确定性介入。
  await h.upstreamUpdate('ph-restart', { content: 'PH-RESTART-BODY', delayMs: 2_000 });
  await h.upstreamUpdate('ph-pause', { content: 'PH-PAUSE-BODY', delayMs: 2_000 });
  // 专供“无预热回归”的全新素材：保证切版后首读是真实回源 MISS。
  await h.upstreamUpdate('ph-plain', { content: 'PH-PLAIN-BODY' });

  // ============ P1. 预热闸门：未全部备齐前任何一台都不能切版；切版后直接 HIT ============
  const specP1: ReleaseSpec = {
    name: 'P1 批次预热发布',
    targetVersion: 'v-ph1',
    routes: phRoutes(600),
    batches: [['p1', 'p2', 'p3']],
    preheat: true,
  };
  const p1 = await h.createRelease(specP1);
  report.true('预热发布单创建成功', p1.id.startsWith('rel-'), p1.id);
  report.eq('发布单持久化了 preheat=on', p1.preheat === true, true);

  // 三台代理都应进入预热（仍在 waiting，未收到切换命令）。
  for (const pid of ['p1', 'p2', 'p3']) {
    await waitPreheat(h, p1.id, pid, (st) => Boolean(st?.commandedAt), `${pid} 收到预热命令`);
  }
  await sleep(120);
  {
    const { release } = await h.getRelease(p1.id);
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`预热期间 ${pid} 阶段保持 waiting（绝不提前切版）`, release.proxies[pid]!.phase, 'waiting');
    }
    report.eq('发布单仍在 running，批次游标停在 0', release.currentBatch, 0);
    // 旧配置下新路径尚未生效：返回 404/NONE，证明预热不改变接入配置。
    const r = await h.proxyGet('p1', '/ph/w1');
    report.eq('预热期间旧版照常服务：新路径尚未生效（404 NONE）', r.status, 404);
    report.eq('预热期间响应头 X-Cache-Status=NONE', r.headers.get('x-cache-status'), 'NONE');
  }

  // 慢回源素材决定预热耗时下限：闸门必须等到它备齐（≥600ms 的真实回源发生）。
  const tGate = Date.now();
  await waitReleaseStatus(h, p1.id, 'completed', 25_000);
  const gateElapsed = Date.now() - tGate;
  report.true(`慢回源素材备齐前闸门不开放（实测放行耗时 ${gateElapsed}ms >= 500ms）`, gateElapsed >= 500, `elapsed=${gateElapsed}ms`);
  {
    const { release } = await h.getRelease(p1.id);
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`P1 完成后 ${pid} applied`, release.proxies[pid]!.phase, 'applied');
      report.eq(`P1 完成后 ${pid} 预热状态为就绪`, release.proxies[pid]!.preheatState?.ready, true);
    }
    report.true('事件流记录了预热闸门开启', release.events.some((e) => e.type === 'preheat-gate-open'));
    report.true('每台代理都有 preheat-ready 事件',
      ['p1', 'p2', 'p3'].every((pid) => release.events.some((e) => e.type === 'preheat-ready' && e.detail?.includes(pid))),
      release.events.map((e) => e.type).join(','));
  }
  {
    // 切版后可直接命中仍有效的预热副本：三条路径首请求即 HIT，无回源。
    for (const pid of ['p1', 'p2', 'p3']) {
      for (const [path, body] of [['/ph/w1', W1], ['/ph/w2', W2], ['/ph/slow', SLOW]] as const) {
        const r = await h.proxyGet(pid, path);
        report.eq(`${pid} ${path} 切版后直接命中预热副本 HIT`, r.headers.get('x-cache-status'), 'HIT');
        report.eq(`${pid} ${path} 内容正确`, await r.text(), body);
      }
    }
    const t0 = Date.now();
    const slow = await h.proxyGet('p1', '/ph/slow');
    const slowMs = Date.now() - t0;
    report.eq('慢素材命中预热缓存（不再等待 600ms 回源）', slow.headers.get('x-cache-status'), 'HIT');
    report.true(`慢素材 HIT 实测 ${slowMs}ms < 200ms`, slowMs < 200, `slowMs=${slowMs}`);
    const st = await h.proxyStatus('p1');
    report.eq('切版后代理的预热任务已清空', st.preheat, null);
  }

  // ============ P2. 批内一台离线：闸门持续关闭；代理上线备齐后才放行 ============
  const specP2: ReleaseSpec = {
    name: 'P2 离线代理的预热闸门',
    targetVersion: 'v-ph2',
    routes: [
      { path: '/ph/w1', assetId: 'ph-w1', ttlSeconds: 600 },
      { path: '/ph/w2', assetId: 'ph-w2', ttlSeconds: 600 },
    ],
    batches: [['p1'], ['p2', 'p3']],
    preheat: true,
  };
  const p2 = await h.createRelease(specP2);
  await waitProxyPhase(h, p2.id, 'p1', 'applied', 12_000); // 第一批只有 p1，很快完成
  await h.stopProxy('p3'); // 第二批预热期间 p3 离线
  await waitPreheat(h, p2.id, 'p2', (st) => st?.ready === true, 'p2 单独备齐');
  await sleep(300);
  {
    const { release } = await h.getRelease(p2.id);
    report.eq('p2 已预热就绪但 p3 离线：p2 仍被闸门挡在 waiting', release.proxies.p2!.phase, 'waiting');
    report.eq('批次游标未前进（第二批未放行）', release.currentBatch, 1);
    const r = await h.proxyGet('p2', '/ph/w1');
    report.eq('闸门关闭期间 p2 仍按旧版（P1）配置服务', r.headers.get('x-cache-status'), 'HIT');
  }
  await h.startProxy('p3');
  await waitReleaseStatus(h, p2.id, 'completed', 25_000);
  {
    const { release } = await h.getRelease(p2.id);
    report.eq('p3 上线并备齐后第二批才放行，发布完成', release.status, 'completed');
    for (const pid of ['p1', 'p2', 'p3']) report.eq(`${pid} 最终 applied`, release.proxies[pid]!.phase, 'applied');
    const r = await h.proxyGet('p3', '/ph/w1');
    report.eq('p3 切版后首请求直接 HIT 预热副本', r.headers.get('x-cache-status'), 'HIT');
  }

  // ============ P3. 放行前确认失效：失效素材必须重新准备，闸门拒绝旧副本 ============
  // ph-inv 是从未被任何代理缓存过的全新素材，且回源延迟 900ms。
  // 先把上游更新到 r2 再建发布，避免任何在途慢回源抢到 r1；失效确认则发生在预热进行中。
  await h.upstreamUpdate('ph-inv', { content: 'PH-INVALIDATE-R2' });
  const specP3: ReleaseSpec = {
    name: 'P3 预热期间失效重备',
    targetVersion: 'v-ph3',
    routes: [
      { path: '/ph/inv', assetId: 'ph-inv', ttlSeconds: 600 },
      { path: '/ph/w2', assetId: 'ph-w2', ttlSeconds: 600 },
    ],
    batches: [['p1', 'p2', 'p3']],
    preheat: true,
  };
  const p3 = await h.createRelease(specP3);
  await waitPreheat(h, p3.id, 'p1', (st) => Boolean(st?.commandedAt), 'P3 p1 预热已开始');
  // 等较快的 ph-w2 就绪、但 ph-inv 仍在 900ms 慢回源中：此时闸门确定未放行。
  await waitFor(
    async () => {
      const { release } = await h.getRelease(p3.id);
      const items = release.proxies.p1!.preheatState?.lastReport?.items ?? [];
      return items.find((i) => i.assetId === 'ph-w2')?.ready === true;
    },
    { timeoutMs: 8_000, intervalMs: 40, label: 'P3 非失效素材先行就绪' },
  );
  {
    const before = await h.getRelease(p3.id);
    report.eq('失效确认前闸门未放行（p3 仍 waiting）', before.release.proxies.p3!.phase, 'waiting');
  }
  // 此刻每台代理的 ph-inv 都还没备齐（900ms 慢回源），确认失效边界：闸门必须继续关闭。
  const inv = await h.invalidate('ph-inv', 'preheat-before-gate');
  {
    // 代理追平失效边界；因重备需要 900ms 慢回源，预热状态可靠地保持/翻回未就绪。
    await waitFor(
      async () => {
        const { release } = await h.getRelease(p3.id);
        return release.proxies.p1!.preheatState?.ready === false;
      },
      { timeoutMs: 8_000, intervalMs: 40, label: '失效后 p1 预热为未就绪' },
    );
    const { release } = await h.getRelease(p3.id);
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`失效重备期间 ${pid} 仍在 waiting（新版未放行）`, release.proxies[pid]!.phase, 'waiting');
    }
    report.true('发布仍未完成（闸门拒绝越过失效边界的旧副本）', release.status === 'running');
  }
  await waitReleaseStatus(h, p3.id, 'completed', 25_000);
  {
    for (const pid of ['p1', 'p2', 'p3']) {
      const r = await h.proxyGet(pid, '/ph/inv');
      report.eq(`${pid} 放行后拿到失效边界之后的新内容`, await r.text(), 'PH-INVALIDATE-R2');
      report.eq(`${pid} 新内容首请求 HIT（重新预热的副本仍有效）`, r.headers.get('x-cache-status'), 'HIT');
      const st = await h.proxyStatus(pid);
      report.eq(`${pid} 失效水位已追平本次边界`, st.invalidations['ph-inv'], inv.epoch);
    }
    // 重新准备后的 fetchedAt 必须晚于失效确认时刻，证明确实重备而非复用旧副本。
    const { release } = await h.getRelease(p3.id);
    const refetchedAt = release.proxies.p1!.preheatState!.lastReport!.items
      .find((i) => i.assetId === 'ph-inv')!.fetchedAt!;
    report.true('失效素材在失效确认之后才被重新准备（fetchedAt > confirmedAt）',
      refetchedAt > inv.confirmedAt, `confirmedAt=${inv.confirmedAt} fetchedAt=${refetchedAt}`);
  }

  // ============ P4. 预热期间发布器重启：状态持久化，重启后接着放行 ============
  const specP4: ReleaseSpec = {
    name: 'P4 发布器重启接手预热',
    targetVersion: 'v-ph4',
    routes: [
      { path: '/ph/w1', assetId: 'ph-w1', ttlSeconds: 600 },
      { path: '/ph/slow', assetId: 'ph-slow', ttlSeconds: 600 },
    ],
    batches: [['p1', 'p2', 'p3']],
    preheat: true,
  };
  const p4 = await h.createRelease(specP4);
  await waitPreheat(h, p4.id, 'p1', (st) => Boolean(st?.commandedAt), 'P4 p1 预热已开始');
  const bootsBefore = (await (await fetch(`${h.publisherUrl}/admin/state`)).json() as {
    state: { bootCount: number };
  }).state.bootCount;
  await h.stopPublisher();
  await h.startPublisher();
  {
    const after = (await (await fetch(`${h.publisherUrl}/admin/state`)).json() as {
      state: { bootCount: number };
    }).state.bootCount;
    report.true('发布器重启后 bootCount 递增', after >= bootsBefore + 1, `${bootsBefore} -> ${after}`);
  }
  await waitReleaseStatus(h, p4.id, 'completed', 25_000);
  {
    const { release } = await h.getRelease(p4.id);
    report.eq('重启接手后预热发布最终 completed', release.status, 'completed');
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`重启接手后 ${pid} applied`, release.proxies[pid]!.phase, 'applied');
    }
    const r = await h.proxyGet('p2', '/ph/slow');
    report.eq('重启后切版仍直接 HIT 预热副本', r.headers.get('x-cache-status'), 'HIT');
  }

  // ============ P5. 预热期间代理重启：复用仍有效的预热结果，不重复回源 ============
  // 先停掉 p2：第二批的预热闸门会一直等它。先用 p1 验证已放行批次，再启动 p2，
  // 它从磁盘的 preheat-job.json 续跑——重启后的就绪上报是发布完成的必要条件，时序无竞态。
  await h.stopProxy('p2');
  const specP5: ReleaseSpec = {
    name: 'P5 代理重启续跑预热',
    targetVersion: 'v-ph5',
    routes: [
      { path: '/ph/w1', assetId: 'ph-w1', ttlSeconds: 600 },
      { path: '/ph/restart', assetId: 'ph-restart', ttlSeconds: 600 },
    ],
    batches: [['p1'], ['p2']],
    preheat: true,
  };
  const p5 = await h.createRelease(specP5);
  await waitProxyPhase(h, p5.id, 'p1', 'applied', 12_000);
  const targetCfg = p5.proxies.p2!.applyConfigVersion!;
  // 第二批因 p2 离线被闸门挡住，发布停在 running。
  await sleep(300);
  report.eq('p2 离线时第二批预热闸门不开放', (await h.getRelease(p5.id)).release.status, 'running');

  // 启动 p2：它此前从未对本发布做过预热，首轮会把两个素材都回源备齐。
  await h.startProxy('p2');
  await waitPreheat(h, p5.id, 'p2', (st) => Boolean(st?.commandedAt), 'P5 p2 启动后开始预热');
  // 在 800ms 慢素材 ph-restart 仍在回源（任务确定未结束）时重启：磁盘上必然还有预热任务。
  await waitFor(
    async () => {
      const st = await h.proxyStatus('p2');
      const slow = (st.preheat?.items ?? []).find((i: { assetId: string }) => i.assetId === 'ph-restart');
      return Boolean(st.preheat?.configVersion === targetCfg && slow && slow.ready === false);
    },
    { timeoutMs: 8_000, intervalMs: 20, label: 'P5 p2 慢素材在途，重启窗口' },
  );
  const w1FetchesBefore = await h.upstreamFetchCount('ph-w1');
  report.true('重启前 ph-w1 已发生预热回源', w1FetchesBefore >= 1, `w1=${w1FetchesBefore}`);

  await h.restartProxy('p2');
  {
    // 重启后磁盘上的预热任务必然恢复（慢素材 2s 窗口远大于重启耗时，重启前任务不可能已结束）。
    const st = await h.proxyStatus('p2');
    report.eq('p2 重启后从磁盘恢复未完成的预热任务', st.preheat?.configVersion, targetCfg);
    // 重启后已备妥的 ph-w1 立即被识别为就绪；后台轮询保证任务继续被驱动。
    const w1Item = (st.preheat?.items ?? []).find((i: { assetId: string }) => i.assetId === 'ph-w1');
    report.eq('恢复后已备妥的 ph-w1 仍判定就绪（缓存副本跨重启仍有效）', w1Item?.ready, true);
  }
  // 重启后是否已收尾取决于重启落点，两种情况都接受：等代理视角就绪或任务已随切换清空。
  await waitFor(
    async () => {
      const st = await h.proxyStatus('p2');
      if (st.preheat === null) return true; // 重启后很快完成并已切版
      return st.preheat.configVersion === targetCfg && st.preheat.ready === true;
    },
    { timeoutMs: 15_000, intervalMs: 40, label: 'P5 p2 重启后就绪或已切版' },
  );
  await waitReleaseStatus(h, p5.id, 'completed', 20_000);
  {
    const w1After = await h.upstreamFetchCount('ph-w1');
    report.eq('p2 重启续跑未对仍有效的 ph-w1 重复回源', w1After, w1FetchesBefore);
    const r = await h.proxyGet('p2', '/ph/w1');
    report.eq('p2 切版后首请求 HIT（复用跨重启的预热副本）', r.headers.get('x-cache-status'), 'HIT');
    const slow = await h.proxyGet('p2', '/ph/restart');
    report.eq('p2 续跑完成的慢素材切版后也直接 HIT', slow.headers.get('x-cache-status'), 'HIT');
    report.eq('慢素材内容正确', await slow.text(), 'PH-RESTART-BODY');
  }

  // ============ P6. 预热期间暂停：未放行新版不生效；继续后 TTL 过期素材被重新准备 ============
  // 全新慢素材 ph-pause 保证暂停请求落在“任何切换之前”的预热窗口。
  const specP6: ReleaseSpec = {
    name: 'P6 预热暂停/继续 与 TTL 重备',
    targetVersion: 'v-ph6',
    routes: [
      { path: '/ph/pause', assetId: 'ph-pause', ttlSeconds: 600 },
      { path: '/ph/fresh', assetId: 'ph-freshen', ttlSeconds: 1 },
    ],
    batches: [['p1', 'p2', 'p3']],
    preheat: true,
  };
  const p6 = await h.createRelease(specP6);
  await waitPreheat(h, p6.id, 'p1', (st) => Boolean(st?.commandedAt), 'P6 p1 预热已开始');
  // 等到快速素材 ph-freshen 已就绪、慢素材 ph-pause 仍在回源：确认尚未放行再暂停。
  await waitFor(
    async () => {
      const { release } = await h.getRelease(p6.id);
      const items = release.proxies.p1!.preheatState?.lastReport?.items ?? [];
      return items.find((i) => i.assetId === 'ph-freshen')?.ready === true;
    },
    { timeoutMs: 8_000, intervalMs: 40, label: 'P6 快速素材先就绪' },
  );
  const beforePause = await h.getRelease(p6.id);
  report.eq('暂停前所有代理都还在 waiting（闸门未开）',
    ['p1', 'p2', 'p3'].every((pid) => beforePause.release.proxies[pid]!.phase === 'waiting'), true);
  await h.releaseAction(p6.id, 'pause');
  // 暂停在下一次心跳推进状态机时立即生效（预热闸门未开，无需等批次边界）。
  await waitReleaseStatus(h, p6.id, 'paused', 8_000);
  const pausedRec = (await h.getRelease(p6.id)).release;
  report.eq('预热期间暂停立即生效（无需等批次边界）', pausedRec.status, 'paused');
  await sleep(400);
  {
    const { release } = await h.getRelease(p6.id);
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`暂停后 ${pid} 从未收到切换命令（phase=waiting）`, release.proxies[pid]!.phase, 'waiting');
    }
    // 旧版（P5）没有 /ph/pause 与 /ph/fresh 路由。
    const r = await h.proxyGet('p1', '/ph/pause');
    report.eq('暂停期间新版不生效：新路径仍 404', r.status, 404);
  }
  // 继续前让 1s TTL 的预热副本先过期，验证放行前要重新准备。
  await sleep(1_300);
  await h.releaseAction(p6.id, 'resume');
  await waitReleaseStatus(h, p6.id, 'completed', 25_000);
  {
    const { release } = await h.getRelease(p6.id);
    report.eq('继续后发布完成', release.status, 'completed');
    for (const pid of ['p1', 'p2', 'p3']) report.eq(`${pid} applied`, release.proxies[pid]!.phase, 'applied');
    // 后台预热循环会在 TTL 到期后重新回源；放行前最后一次心跳的 fetchedAt 距放行不足 1s，
    // 因此切版后首读仍可直接 HIT 重新准备好的副本。
    const r = await h.proxyGet('p2', '/ph/fresh');
    report.eq('TTL 过期素材在放行前已重新准备：切版后 HIT', r.headers.get('x-cache-status'), 'HIT');
    report.eq('内容正确', await r.text(), NEWISH);
  }

  // ============ P7a. 任何切换之前回退：零代理被触及，直接 rolled_back，新版绝不生效 ============
  const specP7: ReleaseSpec = {
    name: 'P7 预热未放行即回退',
    targetVersion: 'v-ph7',
    routes: [{ path: '/ph/never', assetId: 'ph-w1', ttlSeconds: 600 }],
    batches: [['p1', 'p2', 'p3']],
    preheat: true,
  };
  const p7 = await h.createRelease(specP7);
  await waitPreheat(h, p7.id, 'p1', (st) => Boolean(st?.commandedAt), 'P7 p1 预热已开始');
  await h.releaseAction(p7.id, 'rollback');
  await waitReleaseStatus(h, p7.id, 'rolled_back', 15_000);
  {
    const { release } = await h.getRelease(p7.id);
    report.eq('零代理被触及的回退直接到达 rolled_back', release.status, 'rolled_back');
    for (const pid of ['p1', 'p2', 'p3']) {
      report.eq(`${pid} 保持 waiting（从未切换）`, release.proxies[pid]!.phase, 'waiting');
    }
    const r = await h.proxyGet('p1', '/ph/never');
    report.eq('未放行的新版路径不存在（404），新版未生效', r.status, 404);
    const old = await h.proxyGet('p1', '/ph/fresh');
    report.eq('旧版 P6 路由仍正常服务', old.status, 200);
  }

  // ============ P7b. 第一批已切、第二批仍在预热时回退：未放行批次不能生效 ============
  // 两条路径都在 P6 基线中存在（/ph/pause→ph-pause、/ph/fresh→ph-freshen），回退后可直接核对。
  const specP7b: ReleaseSpec = {
    name: 'P7b 部分批次切换后回退',
    targetVersion: 'v-ph7b',
    routes: [
      { path: '/ph/pause', assetId: 'ph-w2', ttlSeconds: 600 }, // 把 /ph/pause 改指 ph-w2
      { path: '/ph/fresh', assetId: 'ph-w1', ttlSeconds: 600 },
    ],
    batches: [['p1'], ['p2', 'p3']],
    preheat: true,
  };
  const p7b = await h.createRelease(specP7b);
  await waitProxyPhase(h, p7b.id, 'p1', 'applied', 12_000);
  await waitPreheat(h, p7b.id, 'p2', (st) => Boolean(st?.commandedAt), 'P7b 第二批预热中');
  await h.releaseAction(p7b.id, 'rollback');
  await waitReleaseStatus(h, p7b.id, 'rolled_back', 20_000);
  {
    const { release } = await h.getRelease(p7b.id);
    report.eq('P7b 回退完成', release.status, 'rolled_back');
    report.eq('已切换的 p1 回退到基线（rolled-back）', release.proxies.p1!.phase, 'rolled-back');
    for (const pid of ['p2', 'p3']) {
      report.eq(`未放行批次的 ${pid} 保持 waiting（新版未生效）`, release.proxies[pid]!.phase, 'waiting');
    }
    // p2/p3 从未切换，仍按 P6 旧映射服务。
    for (const pid of ['p2', 'p3']) {
      const r = await h.proxyGet(pid, '/ph/pause');
      report.eq(`${pid} 未放行的新版未生效，/ph/pause 仍指向 ph-pause`, r.headers.get('x-cache-asset'), 'ph-pause');
    }
    const p1r = await h.proxyGet('p1', '/ph/pause');
    report.eq('p1 已恢复基线映射 /ph/pause -> ph-pause', p1r.headers.get('x-cache-asset'), 'ph-pause');
  }

  // ============ P8. 未开启预热的发布沿用现有切换流程（行为不变） ============
  const specP8: ReleaseSpec = {
    name: 'P8 无预热回归',
    targetVersion: 'v-ph8',
    routes: [{ path: '/ph/plain', assetId: 'ph-plain', ttlSeconds: 600 }],
    batches: [['p1']],
    // 显式不带 preheat 字段。
  };
  const p8 = await h.createRelease(specP8);
  await waitReleaseStatus(h, p8.id, 'completed', 12_000);
  {
    const { release } = await h.getRelease(p8.id);
    report.eq('无预热发布照常完成', release.status, 'completed');
    report.eq('无预热发布不产生预热状态', release.proxies.p1!.preheatState, null);
    const miss = await h.proxyGet('p1', '/ph/plain');
    report.eq('无预热流程：切版后首读为真实回源 MISS（旧行为）', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('MISS 内容正确', await miss.text(), 'PH-PLAIN-BODY');
    const hit = await h.proxyGet('p1', '/ph/plain');
    report.eq('随后 HIT', hit.headers.get('x-cache-status'), 'HIT');
  }
}
