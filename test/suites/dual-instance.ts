import { report } from '../assert.ts';
import { Harness, postJson, waitProxyPhase, waitReleaseStatus } from '../harness.ts';
import { sleep, waitFor } from '../../src/shared/util.ts';
import type { AppliedConfig, HeartbeatRequest, ReleaseSpec } from '../../src/shared/types.ts';

const ALPHA_LATEST = 'ALPHA-R3-AFTER-SECOND-UPDATE';
const GAMMA_R1 = 'GAMMA-R1-BODY';

/** 同 ID 双启动 / 接班 / 迟到心跳 / 发布器重启 的专项发布规格。 */
const r9Spec: ReleaseSpec = {
  name: 'R9 双启动与接班',
  targetVersion: 'v9',
  routes: [
    { path: '/alpha', assetId: 'alpha', ttlSeconds: 600 },
    { path: '/beta', assetId: 'beta', ttlSeconds: 600 },
    { path: '/gamma', assetId: 'gamma', ttlSeconds: 600 },
  ],
  batches: [['p1'], ['p3']],
};

function hbBody(proxyId: string, applied: AppliedConfig, extra: Partial<HeartbeatRequest> = {}): HeartbeatRequest {
  return {
    proxyId,
    pid: process.pid,
    port: 1,
    applied,
    cache: { entries: [], invalidations: {} },
    stats: { hits: 0, misses: 0, stale: 0, errors: 0, noRoute: 0 },
    uptimeMs: 1_000,
    pollMs: 40,
    ...extra,
  };
}

interface ProxyStatus {
  role: string;
  instanceId: string;
  instanceStartedAt: number;
  pid: number;
  config: AppliedConfig;
  cacheEntries: unknown[];
  lastSyncError: string | null;
}

async function proxyStatusAt(url: string): Promise<ProxyStatus> {
  const st = await (await fetch(`${url}/__proxy/status`)).json();
  return st as ProxyStatus;
}

async function heartbeat(h: Harness, body: HeartbeatRequest): Promise<any> {
  const r = await postJson(`${h.publisherUrl}/control/heartbeat`, body);
  return r.data;
}

export async function runDualSuite(h: Harness): Promise<void> {
  report.group('第四组：同 ID 双启动 / 接班首个请求 / 迟到上报 / 发布器重启');

  // ---- 准备：更新上游内容（R9 完成前），让接班实例的 alpha 回源结果明确。 ----
  await h.upstreamUpdate('alpha', { content: ALPHA_LATEST });
  const r9 = await h.createRelease(r9Spec);
  await waitReleaseStatus(h, r9.id, 'completed', 20_000);

  const before = await h.proxyStatus('p1');
  const r9ConfigVersion = (before.config as AppliedConfig).configVersion;
  report.true('R9 完成后 p1 已生效 v9', r9ConfigVersion.includes('v9'), r9ConfigVersion);

  // 同一 ID 的第二份实例：不同端口 + 不同（空）缓存目录，与旧实例同时在线。
  const backupUrl = await h.startProxyInstance('p1', 'late', { applyDelayMs: 0, pollMs: 40 });

  // ============ 1. 双启动：即使端口/缓存目录不同，也只能有一份接素材请求 ============
  // 在任实例仍健康：发布器探测到它活着，新实例只能 standby，不得抢流量。
  await waitFor(
    async () => (await proxyStatusAt(backupUrl)).role === 'standby',
    { timeoutMs: 6_000, intervalMs: 40, label: '同 ID 新实例被冻结为 standby（在任者优先）' },
  );
  {
    const st = await proxyStatusAt(backupUrl);
    const old = await h.proxyStatus('p1');
    report.eq('在任实例继续是 active', old.role, 'active');
    report.eq('同 ID 新实例只能 standby（即使端口/缓存目录不同也只允许一份接请求）',
      st.role, 'standby');
    report.eq('在任实例生效版本仍是 v9', (old.config as AppliedConfig).targetVersion, 'v9');
    report.eq('standby 实例保持初始空配置（不采纳/接管任何发布配置）',
      (st.config as AppliedConfig).configVersion, 'empty');
  }
  {
    // 只有 active 实例接素材请求；standby 对业务请求直接拒绝，避免双份接流量/串报版本。
    const r = await h.proxyGet('p1', '/alpha');
    report.eq('active 在任实例接 /alpha', r.status, 200);
    report.eq('在任实例内容正确', await r.text(), ALPHA_LATEST);
    const s = await fetch(`${backupUrl}/beta`);
    report.eq('standby 新实例拒绝接业务请求（503）', s.status, 503);
    report.eq('standby 响应指出自身角色', s.headers.get('x-proxy-role'), 'standby');
    report.eq('standby 拒绝时不会回源/缓存', s.headers.get('x-cache-status'), 'NONE');
  }

  // ============ 2. 旧代理退出后，新代理即使空缓存也能接班：首个请求即按最后采纳配置 ============
  await h.stopProxy('p1'); // 旧实例退出，发布器探测到不可达后由 standby 接班
  await waitFor(
    async () => (await proxyStatusAt(backupUrl)).role === 'active',
    { timeoutMs: 6_000, intervalMs: 40, label: '旧代理退出后新实例接班为 active' },
  );
  {
    const st = await proxyStatusAt(backupUrl);
    report.eq('旧代理退出后新实例成为唯一 active', st.role, 'active');
    report.true('接班实例缓存目录为空（真正空缓存接班）',
      (st.cacheEntries as unknown[]).length === 0,
      `cacheEntries=${JSON.stringify(st.cacheEntries)}`);
    report.eq('接班实例在首个请求前已恢复最后采纳配置（v9）',
      (st.config as AppliedConfig).targetVersion, 'v9');
    report.eq('接班实例恢复的正是发布器采纳的配置版本',
      (st.config as AppliedConfig).configVersion, r9ConfigVersion);

    // 首个请求就必须按最后采纳的配置处理（路由与 TTL 恢复，不是空配置、也不用等下一批）。
    const first = await fetch(`${backupUrl}/alpha`);
    report.eq('接班实例首个请求 /alpha 路由生效（200）', first.status, 200);
    report.eq('接班实例首个请求即按最后采纳配置 → alpha', first.headers.get('x-cache-asset'), 'alpha');
    report.eq('接班实例首个请求回源拿到最新内容', await first.text(), ALPHA_LATEST);
    report.eq('接班实例首个请求是 MISS（空缓存）', first.headers.get('x-cache-status'), 'MISS');
    report.eq('接班实例首个请求带 R9 配置版本', first.headers.get('x-config-version'), r9ConfigVersion);
    report.eq('接班实例首个请求的 TTL 来自恢复的路由规则（600s）',
      first.headers.get('cache-control'), 'public, max-age=600');
    const second = await fetch(`${backupUrl}/alpha`);
    report.eq('接班实例随后 HIT', second.headers.get('x-cache-status'), 'HIT');
    const beta = await fetch(`${backupUrl}/beta`);
    report.eq('接班实例 TTL/路由一并恢复：/beta 可用', beta.headers.get('x-cache-asset'), 'beta');
  }

  // ============ 3. 发布器停机期间，在任代理继续按当前配置服务 ============
  await h.stopPublisher();
  {
    const r = await fetch(`${backupUrl}/gamma`);
    report.eq('发布器停机期间接班代理继续按当前配置服务 /gamma', r.status, 200);
    report.eq('停机期间 /gamma 素材正确', r.headers.get('x-cache-asset'), 'gamma');
    report.eq('停机期间内容正确', await r.text(), GAMMA_R1);
    const st = await proxyStatusAt(backupUrl);
    report.true('停机期间代理仍在服务（即使心跳失败）', st.role === 'active');
  }
  await h.startPublisher();

  // ============ 4. 旧代理迟到的心跳不能覆盖新代理的实际版本 ============
  {
    await waitFor(
      async () => Boolean((await h.listProxies()).find((p) => p.proxyId === 'p1')?.online),
      { timeoutMs: 6_000, intervalMs: 40, label: '新实例在发布器重新上线' },
    );

    // 构造一条来自“旧实例”的迟到心跳：更早的启动时间 + 假冒的更高版本号。
    const forged = hbBody('p1', {
      configVersion: 'cfg:forged-rel-99:v99:deadbeef',
      routes: [{ path: '/alpha', assetId: 'gamma', ttlSeconds: 1 }],
      releaseId: 'rel-99',
      targetVersion: 'v99-forged',
    }, {
      instanceId: 'old-instance-late-heartbeat',
      instanceStartedAt: Date.now() - 100_000,
      uptimeMs: 500_000,
      pid: 424242,
    });
    const lat = await heartbeat(h, forged);
    report.eq('旧实例迟到心跳被冻结（fenced）', lat.fenced, true);
    report.eq('迟到心跳拿到的角色是 standby', lat.role, 'standby');
    report.eq('迟到心跳拿不到任何切换命令', lat.command?.kind, 'none');

    await sleep(120);
    const proxies = await h.listProxies();
    const p1 = proxies.find((p) => p.proxyId === 'p1')!;
    report.eq('发布器仍采纳新实例的实际版本（v9）', p1.applied?.targetVersion, 'v9');
    report.true('发布器没有被假冒版本覆盖（不是 v99）',
      (p1.applied?.configVersion ?? '') !== 'cfg:forged-rel-99:v99:deadbeef',
      p1.applied?.configVersion ?? '');
    const st = await proxyStatusAt(backupUrl);
    report.eq('新实例本地配置也未被迟到心跳影响', (st.config as AppliedConfig).targetVersion, 'v9');
    report.eq('新实例仍为 active', st.role, 'active');

    const r = await fetch(`${backupUrl}/alpha`);
    report.eq('迟到心跳后新实例仍正常服务', r.status, 200);
    report.eq('内容仍按 v9 路由', r.headers.get('x-cache-asset'), 'alpha');
  }

  // ============ 5. 发布器重启后仍能区分前后任 ============
  {
    const beforeRestart = await proxyStatusAt(backupUrl);
    report.eq('重启前新实例为 active', beforeRestart.role, 'active');
    await h.stopPublisher();
    await h.startPublisher();
    await sleep(150);

    await waitFor(
      async () => (await proxyStatusAt(backupUrl)).role === 'active',
      { timeoutMs: 8_000, intervalMs: 40, label: '发布器重启后新实例仍为 active' },
    );
    const after = await proxyStatusAt(backupUrl);
    report.eq('发布器重启后新实例仍是 active（同一进程延续）', after.role, 'active');
    report.eq('发布器重启后生效版本仍是 v9', (after.config as AppliedConfig).targetVersion, 'v9');

    // 旧实例再次发迟到心跳（同 instanceId）：仍必须被冻结。
    const lateAgain = await heartbeat(h, forgedFromOld());
    report.eq('发布器重启后旧实例迟到心跳仍被冻结', lateAgain.fenced, true);
    const proxies = await h.listProxies();
    report.eq('发布器重启后仍采纳新实例的 v9', proxies.find((p) => p.proxyId === 'p1')?.applied?.targetVersion, 'v9');
    report.true('发布器重启后没有被旧实例版本覆盖',
      (proxies.find((p) => p.proxyId === 'p1')?.applied?.configVersion ?? '').includes('v9'));

    const r = await fetch(`${backupUrl}/alpha`);
    report.eq('重启后新实例继续正确服务', r.headers.get('x-cache-asset'), 'alpha');
  }

  // ============ 6. 当前批只有确认新代理实际生效才放行 ============
  {
    // 先停掉先前接班的 late 实例，让 p1 的默认实例重新成为唯一在任实例。
    await h.stopProxyInstance('late', 'p1');
    // 让 p1/p2 都带长启用延迟，把 R11 卡在“命令已下发、尚未实际生效”的窗口。
    await h.restartProxy('p1', { applyDelayMs: 1_500, pollMs: 40 });
    await h.restartProxy('p2', { applyDelayMs: 1_500, pollMs: 40 });
    const p1Url = h.proxyUrl('p1');

    const r11Spec: ReleaseSpec = {
      name: 'R11 换代发生在当前批',
      targetVersion: 'v11',
      routes: [
        { path: '/alpha', assetId: 'alpha', ttlSeconds: 900 },
        { path: '/beta', assetId: 'beta', ttlSeconds: 900 },
        { path: '/gamma', assetId: 'gamma', ttlSeconds: 900 },
      ],
      batches: [['p1', 'p2'], ['p3']],
    };
    const r11 = await h.createRelease(r11Spec);
    report.true('R11 创建成功', r11.id.startsWith('rel-'), r11.id);
    const r11Version = r11.proxies.p1!.applyConfigVersion!;

    await waitProxyPhase(h, r11.id, 'p1', 'commanded', 10_000);
    await waitProxyPhase(h, r11.id, 'p2', 'commanded', 10_000);
    {
      const { release } = await h.getRelease(r11.id);
      report.eq('当前批进行中：p1 尚未实际生效', release.proxies.p1!.phase, 'commanded');
      report.eq('当前批进行中：p2 尚未实际生效', release.proxies.p2!.phase, 'commanded');
      report.eq('第二批 p3 被闸门挡住', release.proxies.p3!.phase, 'waiting');
      report.eq('尚未完成的发布状态仍为 running', release.status, 'running');
    }

    // 在启用窗口内杀掉 p1：它永远不会真正应用 v11，发布器最后一次采纳的仍是 v9。
    const oldP1 = await proxyStatusAt(p1Url);
    await h.stopProxy('p1');

    // 同 ID 的继任实例：全新空缓存目录，以同样的启用延迟启动并接班。
    const successorUrl = await h.startProxyInstance('p1', 'gate', {
      applyDelayMs: 1_500, pollMs: 40, cacheSubdir: 'proxy-p1-gate',
    });
    await waitFor(
      async () => (await proxyStatusAt(successorUrl)).role === 'active',
      { timeoutMs: 8_000, intervalMs: 40, label: '继任 p1 实例接管为 active' },
    );
    {
      const st = await proxyStatusAt(successorUrl);
      report.eq('接班代理即使那批还没完成，也已恢复发布器最后一次采纳的配置（v9）',
        (st.config as AppliedConfig).targetVersion, 'v9');
      report.eq('接班实例是空缓存', 0, (st.cacheEntries as unknown[]).length);
      report.eq('接班时尚未实际启用 R11（配置版本还不是 v11）',
        (st.config as AppliedConfig).configVersion === r11Version, false);
      report.true('接班实例会按自己的启用延迟去应用 v11（不是直接继承旧实例的 applied）',
        !((st.config as AppliedConfig).configVersion === r11Version));

      // 那批还没完成：首个请求按“发布器最后一次采纳的配置”处理（路由与 TTL 恢复）。
      const first = await fetch(`${successorUrl}/alpha`);
      report.eq('未完成批次期间接班首个请求 /alpha 生效', first.status, 200);
      report.eq('首个请求按最后采纳配置路由 → alpha', first.headers.get('x-cache-asset'), 'alpha');
      report.eq('首个请求的 TTL 来自最后采纳的路由规则（600s）',
        first.headers.get('cache-control'), 'public, max-age=600');
      report.eq('首个请求回源内容正确', await first.text(), ALPHA_LATEST);
    }
    {
      // 继任实例还在自己的启用延迟窗口内，尚未上报 v11 生效；闸门不得沿用旧实例的 applied。
      const { release } = await h.getRelease(r11.id);
      report.true('继任实例尚未确认生效时 p1 不是 applied（不沿用已退出实例的 applied）',
        release.proxies.p1!.phase !== 'applied', `phase=${release.proxies.p1!.phase}`);
      report.eq('继任实例尚未确认生效时第二批 p3 依然 waiting（闸门不放行）',
        release.proxies.p3!.phase, 'waiting');
      report.true('release 记录了实例换代事件',
        release.events.some((e) => e.type === 'proxy-instance-changed'),
        JSON.stringify(release.events.map((e) => e.type)));
    }

    // 已退出的旧实例迟到心跳、并冒充“v11 已生效”：必须被冻结，不能提前放行闸门。
    const forgedOld = hbBody('p1', {
      configVersion: r11Version,
      routes: r11Spec.routes,
      releaseId: r11.id,
      targetVersion: 'v11',
    }, {
      instanceId: oldP1.instanceId,
      instanceStartedAt: oldP1.instanceStartedAt,
      pid: oldP1.pid,
    });
    const late = await heartbeat(h, forgedOld);
    report.eq('旧实例冒充“v11 已生效”的迟到心跳被冻结', late.fenced, true);
    await sleep(60);
    {
      const { release } = await h.getRelease(r11.id);
      report.eq('旧实例迟到心跳后 p1 仍为 commanded（闸门未提前放行）',
        release.proxies.p1!.phase, 'commanded');
      report.eq('旧实例迟到心跳后 p3 仍 waiting', release.proxies.p3!.phase, 'waiting');
      report.eq('发布器仍采纳新实例的实际版本（发布前的 v9）',
        (await h.listProxies()).find((p) => p.proxyId === 'p1')?.applied?.targetVersion, 'v9');
    }

    // 继任实例经过自己的启用延迟，真正应用 v11 并被发布器确认后，当前批才推进、p3 才拿到命令。
    await waitProxyPhase(h, r11.id, 'p1', 'applied', 10_000);
    {
      const { release } = await h.getRelease(r11.id);
      report.eq('继任实例实际生效后 p1 方为 applied', release.proxies.p1!.phase, 'applied');
      const idxChanged = release.events.findIndex((e) => e.type === 'proxy-instance-changed');
      const idxApplied = release.events.findIndex(
        (e, i) => i > idxChanged && e.type === 'proxy-applied' && (e.detail ?? '').includes('p1'),
      );
      report.true('新一代 p1 的实际生效在“换代事件”之后被认可',
        idxChanged >= 0 && idxApplied > idxChanged,
        JSON.stringify(release.events.slice(-8).map((e) => `${e.type}:${e.detail ?? ''}`)));
    }
    await waitReleaseStatus(h, r11.id, 'completed', 20_000);
    {
      const { release } = await h.getRelease(r11.id);
      report.eq('新一代代理实际生效后 R11 最终 completed', release.status, 'completed');
      report.eq('p1（继任实例）applied v11', release.proxies.p1!.phase, 'applied');
      report.eq('p2 applied v11', release.proxies.p2!.phase, 'applied');
      report.eq('p3 在继任者实际生效后才被放行并 applied', release.proxies.p3!.phase, 'applied');
    }

    const final = await fetch(`${successorUrl}/gamma`);
    report.eq('R11 完成后继任实例继续按 v11 配置服务 /gamma', final.status, 200);
    report.eq('继任实例 TTL 已切到 v11 路由（900s）', final.headers.get('cache-control'), 'public, max-age=900');
  }
}

function forgedFromOld(): HeartbeatRequest {
  return hbBody('p1', {
    configVersion: 'cfg:forged-rel-98:v98:cafebabe',
    routes: [{ path: '/alpha', assetId: 'gamma', ttlSeconds: 1 }],
    releaseId: 'rel-98',
    targetVersion: 'v98-forged',
  }, {
    instanceId: 'old-instance-late-heartbeat',
    instanceStartedAt: Date.now() - 100_000,
    pid: 424242,
  });
}
