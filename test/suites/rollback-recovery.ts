import { report } from '../assert.ts';
import {
  Harness,
  getJson,
  sleep,
  waitProxyPhase,
  waitReleaseStatus,
} from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import { ReleaseEngine } from '../../src/publisher/engine.ts';
import type { HeartbeatRequest, ReleaseRecord, ReleaseSpec } from '../../src/shared/types.ts';

// 本套件使用专用代理（p-loss / p-rbloss / p-cancel / p-pub / p-proxy）与专用素材，
// 与前三组套件的 p1/p2/p3 状态完全隔离；所有故障规则都在发布器内存中，用例结束即重置。
const FX_BASE = 'FX-BASE-BODY';
const FX_NEW = 'FX-NEW-BODY';
const FX_NEW2 = 'FX-NEW2-BODY';
const RL_BASE = 'RL-BASE-BODY';
const RL_NEW = 'RL-NEW-BODY';
const CX_BASE = 'CX-BASE-BODY';
const CX_NEW = 'CX-NEW-BODY';
const PP_BASE = 'PP-BASE-BODY';
const PP_NEW = 'PP-NEW-BODY';
const PX_BASE = 'PX-BASE-BODY';
const PX_NEW = 'PX-NEW-BODY';
const PX_NEW2 = 'PX-NEW2-BODY';

const CANCEL_DELAY_MS = 2_200;
const PUB_RESTART_DELAY_MS = 1_400;
const PROXY_RESTART_DELAY_MS = 2_000;

async function statusConfigVersion(h: Harness, pid: string): Promise<string> {
  const st = await h.proxyStatus(pid);
  return (st.config as { configVersion: string }).configVersion;
}

async function waitProxyPending(h: Harness, pid: string, expected: string | null, timeoutMs = 6_000): Promise<void> {
  await waitFor(
    async () => ((await h.proxyStatus(pid)).pendingEnable ?? null) === expected,
    { timeoutMs, intervalMs: 20, label: `${pid} pendingEnable=${expected ?? 'null'}` },
  );
}

/** 单场景隔离：一个场景的超时/异常不会吞掉其它三类验证的结果。 */
async function scenario(name: string, fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
  } catch (err) {
    report.ok(`场景【${name}】正常完成`, false, (err as Error).stack ?? String(err));
  }
}

export async function runRollbackRecoverySuite(h: Harness): Promise<void> {
  report.group('第四组：响应丢失 / 延迟切换撤销 / 回退重启接手（回退不再卡死）');

  // ---- 专用素材（新素材 id，PUT 即创建 revision=1）----
  await h.upstreamUpdate('fx-base', { content: FX_BASE });
  await h.upstreamUpdate('fx-new', { content: FX_NEW });
  await h.upstreamUpdate('fx-new2', { content: FX_NEW2 });
  await h.upstreamUpdate('rl-base', { content: RL_BASE });
  await h.upstreamUpdate('rl-new', { content: RL_NEW });
  await h.upstreamUpdate('cx-base', { content: CX_BASE });
  await h.upstreamUpdate('cx-new', { content: CX_NEW });
  await h.upstreamUpdate('pp-base', { content: PP_BASE });
  await h.upstreamUpdate('pp-new', { content: PP_NEW });
  await h.upstreamUpdate('px-base', { content: PX_BASE });
  await h.upstreamUpdate('px-new', { content: PX_NEW });
  await h.upstreamUpdate('px-new2', { content: PX_NEW2 });

  // ---- 五个专用代理，先以零启用延迟启动 ----
  for (const id of ['p-loss', 'p-rbloss', 'p-cancel', 'p-pub', 'p-proxy']) {
    await h.startProxy(id, { applyDelayMs: 0, pollMs: 30 });
  }

  /** 在某专用代理上先发布一份“基线配置”并预热内容缓存，返回基线配置版本键。 */
  async function establishBase(
    pid: string,
    asset: string,
    body: string,
    targetVersion: string,
    path = '/base',
  ): Promise<string> {
    const spec: ReleaseSpec = {
      name: `${pid} 回退基线`,
      targetVersion,
      routes: [{ path, assetId: asset, ttlSeconds: 600 }],
      batches: [[pid]],
    };
    const rel = await h.createRelease(spec);
    await waitReleaseStatus(h, rel.id, 'completed', 12_000);
    const cfg = rel.proxies[pid]!.applyConfigVersion!;
    const r = await h.proxyGet(pid, path);
    report.eq(`[${pid}] 基线 ${path} 可读且内容正确`, await r.text(), body);
    report.eq(`[${pid}] 基线路由素材为 ${asset}`, r.headers.get('x-cache-asset'), asset);
    return cfg;
  }

  // ============ 场景 1：apply（切换）响应丢失，回退直接收敛，不卡 rolling_back ============
  await scenario('切换响应丢失后回退', async () => {
    await h.resetPublisherFaults();
    const baseCfg = await establishBase('p-loss', 'fx-base', FX_BASE, 'fx-base-v1', '/fx');

    // 持续丢弃该代理的 apply 心跳响应：模拟切换命令反复在响应链路上丢失，
    // 代理在回退生效前始终拿不到切换。
    const rule = await h.addPublisherFault({
      proxyId: 'p-loss', commandKind: 'apply', mode: 'drop', times: 12,
    });
    const switchSpec: ReleaseSpec = {
      name: 'FX 切换响应丢失演练',
      targetVersion: 'fx-new-v1',
      routes: [{ path: '/fx', assetId: 'fx-new', ttlSeconds: 600 }],
      batches: [['p-loss']],
    };
    const rel = await h.createRelease(switchSpec);
    const switchCfg = rel.proxies['p-loss']!.applyConfigVersion!;
    await waitProxyPhase(h, rel.id, 'p-loss', 'commanded', 8_000);
    const hitRule = await h.waitFaultHits(rule.id, 1, 8_000);
    report.true('发布器故障钩子确实丢弃了 apply 响应（hits>=1）', hitRule.hits >= 1, `hits=${hitRule.hits}`);

    await h.releaseAction(rel.id, 'rollback');
    await h.resetPublisherFaults(); // 后续心跳恢复正常，回退命令可送达

    const done = await waitReleaseStatus(h, rel.id, 'rolled_back', 12_000);
    const detail = await h.getRelease(rel.id);
    const ps = detail.release.proxies['p-loss']!;
    report.eq('切换响应丢失后发布单最终 rolled_back（旧实现会永久卡在 rolling_back）', done.status, 'rolled_back');
    report.eq('p-loss 阶段为 rolled-back', ps.phase, 'rolled-back');
    report.eq('p-loss 回退基线正是切换前配置', ps.baseline?.configVersion, baseCfg);
    report.eq('p-loss 回退上报版本与基线一致', ps.rollbackAppliedVersion, baseCfg);
    // apply 响应反复丢失、代理始终在基线且无挂起启用时，引擎可直接判定 rolled-back
    // （事件链 rollback-requested -> proxy-rolled-back -> rolled-back）；
    // 经过 rollback-commanded 的路径在场景 2/3/6 中另行覆盖。
    const eventTypes = detail.release.events.map((e) => e.type);
    report.true('事件流完整记录回退收敛（rollback-requested/proxy-rolled-back/rolled-back）',
      eventTypes.includes('rollback-requested')
      && eventTypes.includes('proxy-rolled-back')
      && eventTypes.includes('rolled-back'),
      eventTypes.join(','));

    const stCfg = await statusConfigVersion(h, 'p-loss');
    report.eq('代理实际生效配置回到基线版本键', stCfg, baseCfg);
    const fx = await h.proxyGet('p-loss', '/fx');
    report.eq('回退后 /fx 路由恢复 -> fx-base', fx.headers.get('x-cache-asset'), 'fx-base');
    report.eq('回退后 /fx 内容仍为基线 FX-BASE-BODY', await fx.text(), FX_BASE);
    report.true('整个过程中新版本配置从未在代理落盘生效',
      !h.readServiceLog('proxy-p-loss').includes(`配置生效 ${switchCfg}`));
  });

  // ============ 场景 2：rollback（回退）响应丢失，状态机不得回退阶段、必须幂等重发收敛 ============
  await scenario('回退响应丢失后重发收敛', async () => {
    await h.resetPublisherFaults();
    const baseCfg = await establishBase('p-rbloss', 'rl-base', RL_BASE, 'rl-base-v1', '/rl');

    const dropRollback = await h.addPublisherFault({
      proxyId: 'p-rbloss', commandKind: 'rollback', mode: 'drop', times: 1,
    });
    const switchSpec: ReleaseSpec = {
      name: 'RL 回退响应丢失演练',
      targetVersion: 'rl-new-v1',
      routes: [{ path: '/rl', assetId: 'rl-new', ttlSeconds: 600 }],
      batches: [['p-rbloss']],
    };
    const rel = await h.createRelease(switchSpec);
    // 零启用延迟：切换正常完成（故障规则只匹配 rollback）。
    await waitReleaseStatus(h, rel.id, 'completed', 12_000);
    report.eq('切换本身正常 completed', (await h.getRelease(rel.id)).release.status, 'completed');

    await h.releaseAction(rel.id, 'rollback');
    const hit = await h.waitFaultHits(dropRollback.id, 1, 8_000);
    report.true('首个 rollback 响应被故障钩子丢弃（hits=1）', hit.hits === 1, `hits=${hit.hits}`);

    const done = await waitReleaseStatus(h, rel.id, 'rolled_back', 12_000);
    const detail = await h.getRelease(rel.id);
    const ps = detail.release.proxies['p-rbloss']!;
    report.eq('回退响应丢失后靠幂等重发收敛到 rolled_back（旧实现阶段回退导致永久卡死）',
      done.status, 'rolled_back');
    report.eq('p-rbloss 阶段 rolled-back', ps.phase, 'rolled-back');
    report.eq('回退目标是切换前 RL 基线', ps.baseline?.configVersion, baseCfg);
    // 至少发出过两次 rollback 命令（首次丢失 + 重发）：以事件/持久状态可观测为准。
    report.true('回退命令状态已持久化（rollbackConfigVersion=基线）',
      ps.rollbackConfigVersion === baseCfg);

    const st = await h.proxyStatus('p-rbloss');
    report.eq('代理状态显示 targetVersion 回到 rl-base-v1',
      (st.config as { targetVersion?: string }).targetVersion, 'rl-base-v1');
    const rl = await h.proxyGet('p-rbloss', '/rl');
    report.eq('p-rbloss /rl 恢复 rl-base 素材', rl.headers.get('x-cache-asset'), 'rl-base');
    report.eq('p-rbloss /rl 内容为 RL-BASE-BODY', await rl.text(), RL_BASE);
    await h.resetPublisherFaults();
  });

  // ============ 场景 3：代理仍在启用等待窗口时撤销切换；回退响应还丢了一次 ============
  await scenario('延迟切换在等待结束前撤销', async () => {
    await h.resetPublisherFaults();
    const baseCfg = await establishBase('p-cancel', 'cx-base', CX_BASE, 'cx-base-v1', '/cx');

    // 给 p-cancel 装上长启用延迟：apply 已接收但定时器未触发，期间配置仍是基线。
    await h.restartProxy('p-cancel', { applyDelayMs: CANCEL_DELAY_MS, pollMs: 30 });
    const st0 = await h.proxyStatus('p-cancel');
    report.eq('p-cancel 重启后仍恢复基线配置', (st0.config as { configVersion: string }).configVersion, baseCfg);
    report.eq('p-cancel 启用延迟已生效（观测值）', st0.applyDelayMs, CANCEL_DELAY_MS);

    // 首个 rollback 响应也丢弃一次：撤销必须靠后续心跳重发完成，更接近真实故障叠加。
    const dropFirstRollback = await h.addPublisherFault({
      proxyId: 'p-cancel', commandKind: 'rollback', mode: 'drop', times: 1,
    });
    const switchSpec: ReleaseSpec = {
      name: 'CX 延迟切换撤销演练',
      targetVersion: 'cx-new-v1',
      routes: [{ path: '/cx', assetId: 'cx-new', ttlSeconds: 600 }],
      batches: [['p-cancel']],
    };
    const rel = await h.createRelease(switchSpec);
    const switchCfg = rel.proxies['p-cancel']!.applyConfigVersion!;
    await waitProxyPhase(h, rel.id, 'p-cancel', 'commanded', 8_000);
    const commandedAt = (await h.getRelease(rel.id)).release.proxies['p-cancel']!.commandedAt!;

    // 代理侧应已挂起目标为 switchCfg 的延迟启用，且当前生效配置仍是基线。
    await waitProxyPending(h, 'p-cancel', switchCfg, 6_000);
    const stPending = await h.proxyStatus('p-cancel');
    report.eq('等待窗口内当前生效配置仍是基线（业务按基线处理）',
      (stPending.config as { configVersion: string }).configVersion, baseCfg);
    report.eq('代理上报挂起的延迟启用目标为新版本', stPending.pendingEnable, switchCfg);

    const rollbackAt = Date.now();
    await h.releaseAction(rel.id, 'rollback');
    const dropped = await h.waitFaultHits(dropFirstRollback.id, 1, 8_000);
    report.true('撤销途中首个 rollback 响应丢失一次', dropped.hits === 1, `hits=${dropped.hits}`);

    const done = await waitReleaseStatus(h, rel.id, 'rolled_back', 10_000);
    const finishedAt = Date.now();
    const convergeMs = finishedAt - rollbackAt;
    const beforeDeadlineMs = finishedAt - commandedAt;
    report.eq('延迟撤销场景发布单 rolled_back', done.status, 'rolled_back');
    report.true(`回退在原启用延迟（${CANCEL_DELAY_MS}ms）结束前完成（实际命令后 ${convergeMs}ms / 命令下发后 ${beforeDeadlineMs}ms）`,
      beforeDeadlineMs < CANCEL_DELAY_MS - 200,
      `beforeDeadline=${beforeDeadlineMs}ms delay=${CANCEL_DELAY_MS}ms`);

    const detail = await h.getRelease(rel.id);
    report.eq('p-cancel phase rolled-back', detail.release.proxies['p-cancel']!.phase, 'rolled-back');
    report.eq('p-cancel 基线配置版本正确', detail.release.proxies['p-cancel']!.baseline?.configVersion, baseCfg);

    // 撤销立即体现在代理观测面：挂起定时器已取消，生效配置回到基线。
    await waitProxyPending(h, 'p-cancel', null, 4_000);
    const stAfter = await h.proxyStatus('p-cancel');
    report.eq('撤销后代理无挂起启用', stAfter.pendingEnable ?? null, null);
    report.eq('撤销后代理生效配置为基线', (stAfter.config as { configVersion: string }).configVersion, baseCfg);
    const cx = await h.proxyGet('p-cancel', '/cx');
    report.eq('撤销后 /cx 仍路由 cx-base', cx.headers.get('x-cache-asset'), 'cx-base');
    report.eq('撤销后 /cx 内容为 CX-BASE-BODY（等待期内业务未被切走）', await cx.text(), CX_BASE);

    // 关键不变量：越过原延迟窗口之后，迟到的延迟切换也绝不能再启用新版。
    const waitPastDeadline = Math.max(0, commandedAt + CANCEL_DELAY_MS + 800 - Date.now());
    await sleep(waitPastDeadline);
    const stLate = await h.proxyStatus('p-cancel');
    report.eq('越过原启用延迟后配置仍是基线（迟到切换未生效）',
      (stLate.config as { configVersion: string }).configVersion, baseCfg);
    report.eq('越过延迟后仍无挂起启用', stLate.pendingEnable ?? null, null);
    const cxFuture = await h.proxyGet('p-cancel', '/cx');
    report.eq('越过延迟后 /cx 内容仍为 CX-BASE-BODY', await cxFuture.text(), CX_BASE);
    const log = h.readServiceLog('proxy-p-cancel');
    report.true('代理日志中从未出现新版本配置“配置生效”记录',
      !log.includes(`配置生效 ${switchCfg}`),
      log.split('\n').filter((l) => l.includes(switchCfg)).join(' | ').slice(0, 300));
    report.true('代理日志记录了撤销挂起切换的动作',
      log.includes('已撤销挂起切换') || log.includes('与当前生效配置一致'));
    await h.resetPublisherFaults();
  });

  // ============ 场景 4：回退途中发布器重启，重启后接手完成回退 ============
  await scenario('发布器重启接手回退', async () => {
    await h.resetPublisherFaults();
    const baseCfg = await establishBase('p-pub', 'pp-base', PP_BASE, 'pp-base-v1', '/pp');
    await h.restartProxy('p-pub', { applyDelayMs: PUB_RESTART_DELAY_MS, pollMs: 30 });

    const rel = await h.createRelease({
      name: 'PP 发布器重启接手回退',
      targetVersion: 'pp-new-v1',
      routes: [{ path: '/pp', assetId: 'pp-new', ttlSeconds: 600 }],
      batches: [['p-pub']],
    });
    await waitProxyPhase(h, rel.id, 'p-pub', 'commanded', 8_000);

    // 回退已持久化后立刻杀掉发布器（同端口、同数据目录），再重启。
    await h.releaseAction(rel.id, 'rollback');
    await h.stopPublisher();
    await h.startPublisher();
    const health = await getJson<{ bootCount: number }>(`${h.publisherUrl}/healthz`);
    report.true('发布器重启后健康检查恢复且 bootCount 递增', typeof health.data.bootCount === 'number' && health.data.bootCount >= 2,
      `bootCount=${health.data.bootCount}`);

    const done = await waitReleaseStatus(h, rel.id, 'rolled_back', 25_000);
    const detail = await h.getRelease(rel.id);
    const ps = detail.release.proxies['p-pub']!;
    report.eq('发布器重启接手后回退完成 rolled_back', done.status, 'rolled_back');
    report.eq('p-pub phase rolled-back', ps.phase, 'rolled-back');
    report.eq('p-pub 恢复的是重启前捕获的基线', ps.baseline?.configVersion, baseCfg);

    const proxies = await h.listProxies();
    const live = proxies.find((p) => p.proxyId === 'p-pub');
    report.true('重启后 p-pub 重新心跳注册且在线', Boolean(live?.online), JSON.stringify(live ? { online: live.online } : null));
    report.eq('发布器视角 p-pub targetVersion 回到 pp-base-v1', live?.applied?.targetVersion, 'pp-base-v1');
    const pp = await h.proxyGet('p-pub', '/pp');
    report.eq('发布器重启接手后 p-pub /pp 恢复 pp-base', pp.headers.get('x-cache-asset'), 'pp-base');
    report.eq('p-pub /pp 内容为 PP-BASE-BODY', await pp.text(), PP_BASE);
    await h.resetPublisherFaults();
  });

  // ============ 场景 5：代理在延迟撤销窗口内重启，新进程从磁盘基线接手回退 ============
  await scenario('代理重启接手撤销（切换未落盘）', async () => {
    await h.resetPublisherFaults();
    const baseCfg = await establishBase('p-proxy', 'px-base', PX_BASE, 'px-base-v1', '/px');
    await h.restartProxy('p-proxy', { applyDelayMs: PROXY_RESTART_DELAY_MS, pollMs: 30 });

    const rel = await h.createRelease({
      name: 'PX 代理重启撤销窗口',
      targetVersion: 'px-new-v1',
      routes: [{ path: '/px', assetId: 'px-new', ttlSeconds: 600 }],
      batches: [['p-proxy']],
    });
    const switchCfg = rel.proxies['p-proxy']!.applyConfigVersion!;
    await waitProxyPhase(h, rel.id, 'p-proxy', 'commanded', 8_000);
    await waitProxyPending(h, 'p-proxy', switchCfg, 6_000);

    await h.releaseAction(rel.id, 'rollback');
    // 旧进程带着未触发的延迟定时器被杀掉；切换从未写入 applied-config.json。
    await h.restartProxy('p-proxy', { applyDelayMs: 0, pollMs: 30 });

    const done = await waitReleaseStatus(h, rel.id, 'rolled_back', 12_000);
    report.eq('代理重启后首次对账即接手，回退 rolled_back', done.status, 'rolled_back');
    const st = await h.proxyStatus('p-proxy');
    report.eq('重启后的新进程从磁盘恢复基线配置', (st.config as { configVersion: string }).configVersion, baseCfg);
    report.eq('重启后 targetVersion=px-base-v1', (st.config as { targetVersion?: string }).targetVersion, 'px-base-v1');
    report.eq('新进程无挂起延迟启用', st.pendingEnable ?? null, null);
    const px = await h.proxyGet('p-proxy', '/px');
    report.eq('代理重启接手后 /px 命中 px-base 缓存', px.headers.get('x-cache-asset'), 'px-base');
    report.eq('代理重启接手后 /px 内容为 PX-BASE-BODY', await px.text(), PX_BASE);
  });

  // ============ 场景 6：代理已启用新版且回退响应丢失后重启，从磁盘新版继续被回退 ============
  await scenario('代理重启接手已生效切换的回退', async () => {
    await h.resetPublisherFaults();
    const baseCfg = await establishBase('p-proxy', 'px-base', PX_BASE, 'px-base-v1', '/px');

    // 让 p-proxy 以零延迟跑第二个切换发布，并丢弃首个 rollback 响应，
    // 使代理磁盘上持久化的是新版配置、发布器停在 rollback-commanded。
    const dropRollback = await h.addPublisherFault({
      proxyId: 'p-proxy', commandKind: 'rollback', mode: 'drop', times: 1,
    });
    const rel = await h.createRelease({
      name: 'PX 已切换后回退丢失+代理重启',
      targetVersion: 'px-new2-v1',
      routes: [{ path: '/px', assetId: 'px-new2', ttlSeconds: 600 }],
      batches: [['p-proxy']],
    });
    const switchCfg2 = rel.proxies['p-proxy']!.applyConfigVersion!;
    await waitReleaseStatus(h, rel.id, 'completed', 12_000);
    report.eq('第二次切换正常 completed', (await h.getRelease(rel.id)).release.status, 'completed');
    report.eq('代理磁盘/内存已是新版配置', await statusConfigVersion(h, 'p-proxy'), switchCfg2);

    await h.releaseAction(rel.id, 'rollback');
    await h.waitFaultHits(dropRollback.id, 1, 8_000);
    // 回退响应丢失：代理仍停在新版，applied-config.json 也是新版。
    report.eq('回退响应丢失后代理仍上报新版', await statusConfigVersion(h, 'p-proxy'), switchCfg2);

    await h.restartProxy('p-proxy', { applyDelayMs: 0, pollMs: 30 });
    const done = await waitReleaseStatus(h, rel.id, 'rolled_back', 12_000);
    const detail = await h.getRelease(rel.id);
    report.eq('代理带着新版磁盘配置重启后，回退仍被接手到 rolled_back', done.status, 'rolled_back');
    report.eq('p-proxy phase rolled-back', detail.release.proxies['p-proxy']!.phase, 'rolled-back');
    report.eq('最终基线仍是 px-base-v1 配置', detail.release.proxies['p-proxy']!.baseline?.configVersion, baseCfg);
    const st = await h.proxyStatus('p-proxy');
    report.eq('重启并完成回退后配置版本回到基线', (st.config as { configVersion: string }).configVersion, baseCfg);
    const px = await h.proxyGet('p-proxy', '/px');
    report.eq('最终 /px 恢复 px-base', px.headers.get('x-cache-asset'), 'px-base');
    report.eq('最终 /px 内容为 PX-BASE-BODY', await px.text(), PX_BASE);
    await h.resetPublisherFaults();
  });

  // ============ 场景 7：切换从未下发（批次代理始终离线），回退直接结束 ============
  await scenario('尚未下发切换的发布单直接结束回退', async () => {
    await h.resetPublisherFaults();
    const ghostSpec: ReleaseSpec = {
      name: 'GHOST 批次代理从未上线',
      targetVersion: 'ghost-v1',
      routes: [{ path: '/ghost', assetId: 'fx-base', ttlSeconds: 600 }],
      batches: [['p-ghost']], // 测试栈中从不启动 p-ghost
    };
    const rel = await h.createRelease(ghostSpec);
    report.eq('创建后 p-ghost 处于 waiting（未收到任何命令）',
      (await h.getRelease(rel.id)).release.proxies['p-ghost']!.phase, 'waiting');

    const rb = await h.releaseAction(rel.id, 'rollback');
    report.eq('回退请求直接得到 rolled_back（不等待离线代理心跳）', rb.status, 'rolled_back');
    const detail = await h.getRelease(rel.id);
    report.eq('持久化发布单状态为 rolled_back', detail.release.status, 'rolled_back');
    report.eq('p-ghost 始终保持 waiting（从未被本发布触及）',
      detail.release.proxies['p-ghost']!.phase, 'waiting');
    report.true('事件流包含回退终态事件',
      detail.release.events.some((e) => e.type === 'rolled-back'),
      detail.release.events.map((e) => e.type).join(','));

    // 终态释放“同一时刻只有一个未结束发布”的约束，可立即创建新发布；
    // 新发布的批次代理仍离线，回退同样直接结束。
    const next = await h.createRelease({ ...ghostSpec, name: 'GHOST 之后的新发布', targetVersion: 'ghost-v2' });
    report.true('直接回退结束后可立即创建新发布', typeof next.id === 'string' && next.id.startsWith('rel-'), next.id);
    const rb2 = await h.releaseAction(next.id, 'rollback');
    report.eq('新的未下发发布同样直接 rolled_back', rb2.status, 'rolled_back');
  });

  // ============ 进程内状态机确定性用例：精确锁定“响应丢失不卡死”的分支 ============
  runEngineDeterministicChecks();

  await h.resetPublisherFaults();
  await sleep(30);
}

/** 不依赖时序的引擎级回归：直接构造心跳序列，覆盖旧实现卡死的两个分支与栅栏语义。 */
function runEngineDeterministicChecks(): void {
  const group = '第四组·引擎状态机确定性用例';
  console.log(`\n  -- ${group} --`);

  function makeEngine(): { eng: ReleaseEngine; state: { nextReleaseSeq: number; nextEpoch: number; releases: ReleaseRecord[]; invalidations: unknown[] } } {
    const state = { nextReleaseSeq: 0, nextEpoch: 0, releases: [] as ReleaseRecord[], invalidations: [] };
    const eng = new ReleaseEngine(state as never, () => undefined);
    return { eng, state };
  }
  function hb(pid: string, cfg: string, pending: string | null = null): HeartbeatRequest {
    return {
      proxyId: pid, pid: 1, port: 1,
      applied: { configVersion: cfg, routes: [] },
      cache: { entries: [], invalidations: {} },
      stats: { hits: 0, misses: 0, stale: 0, errors: 0, noRoute: 0 },
      uptimeMs: 1, pendingEnable: pending,
    };
  }
  const spec: ReleaseSpec = {
    targetVersion: 'v2',
    routes: [{ path: '/a', assetId: 'x', ttlSeconds: 60 }],
    batches: [['p1']],
  };
  const check = (name: string, cond: boolean, detail = ''): void => report.ok(`[引擎] ${name}`, cond, detail);

  // D1：rollback 响应丢失 -> 旧实现把 rollback-commanded 回退成 applied 后永久卡死。
  {
    const { eng } = makeEngine();
    const rel = eng.createRelease(spec);
    const A = rel.proxies.p1!.applyConfigVersion!;
    eng.handleHeartbeat(hb('p1', 'empty'));
    eng.handleHeartbeat(hb('p1', A));
    eng.rollback(rel.id);
    eng.handleHeartbeat(hb('p1', A)); // 下发 rollback
    eng.handleHeartbeat(hb('p1', A)); // 响应丢失，代理仍在新版
    check('回退响应丢失后阶段不回退为 applied', eng.get(rel.id).proxies.p1!.phase === 'rollback-commanded',
      eng.get(rel.id).proxies.p1!.phase);
    eng.handleHeartbeat(hb('p1', 'empty')); // 重发送达，回到基线
    check('回退响应丢失序列最终 rolled_back', eng.get(rel.id).status === 'rolled_back', eng.get(rel.id).status);
    const late = eng.handleHeartbeat(hb('p1', A)); // 终态后的迟到新版上报
    check('终态发布单不再产生任何命令（迟到切换无门可入）', late.kind === 'none');
  }

  // D2：apply 响应丢失，phase=commanded 且代理仍报基线 -> 直接结束回退。
  {
    const { eng } = makeEngine();
    const rel = eng.createRelease(spec);
    eng.handleHeartbeat(hb('p1', 'empty')); // apply 已生成但响应丢失
    eng.rollback(rel.id);
    const cmd = eng.handleHeartbeat(hb('p1', 'empty', null));
    check('apply 丢失后首个回退心跳即 rolled-back', eng.get(rel.id).status === 'rolled_back', eng.get(rel.id).status);
    check('该分支无需再下发命令', cmd.kind === 'none');
  }

  // D3：延迟启用挂起期间，引擎不得提前宣告回退完成；pending 清除后才完成。
  {
    const { eng } = makeEngine();
    const rel = eng.createRelease(spec);
    const A = rel.proxies.p1!.applyConfigVersion!;
    eng.handleHeartbeat(hb('p1', 'empty')); // 代理收到 apply 并挂起延迟
    eng.rollback(rel.id);
    eng.handleHeartbeat(hb('p1', 'empty', A)); // 仍有挂起切换
    check('pendingEnable 非空时回退保持 rolling_back', eng.get(rel.id).status === 'rolling_back', eng.get(rel.id).status);
    eng.handleHeartbeat(hb('p1', 'empty', null)); // 撤销完成
    check('挂起清除后回退完成', eng.get(rel.id).status === 'rolled_back', eng.get(rel.id).status);
  }

  // D4：多批次中尚未下发切换的 waiting 代理不阻塞回退完成。
  {
    const { eng } = makeEngine();
    const multi: ReleaseSpec = {
      targetVersion: 'v3',
      routes: [{ path: '/a', assetId: 'x', ttlSeconds: 60 }],
      batches: [['p1'], ['p2']],
    };
    const rel = eng.createRelease(multi);
    const A1 = rel.proxies.p1!.applyConfigVersion!;
    eng.handleHeartbeat(hb('p1', 'empty'));
    eng.handleHeartbeat(hb('p1', A1)); // 第一批生效，游标前进
    eng.rollback(rel.id);
    eng.handleHeartbeat(hb('p1', A1));
    eng.handleHeartbeat(hb('p1', 'empty'));
    check('未触及的 p2 保持 waiting', eng.get(rel.id).proxies.p2!.phase === 'waiting');
    check('含未下发代理的发布单仍直接 rolled_back', eng.get(rel.id).status === 'rolled_back', eng.get(rel.id).status);
  }

  // D5：所有代理都 waiting（切换命令从未下发，例如批次代理离线），rollback 直接终态。
  {
    const { eng } = makeEngine();
    const rel = eng.createRelease(spec);
    const rb = eng.rollback(rel.id);
    check('全部 waiting 时 rollback 立即 rolled_back', rb.status === 'rolled_back', rb.status);
    check('离线代理保持 waiting 且不阻塞终态', eng.get(rel.id).proxies.p1!.phase === 'waiting');
  }
}
