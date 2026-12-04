import { report } from '../assert.ts';
import { Harness, postJson, sleep, waitReleaseStatus } from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import type { ReleaseSpec } from '../../src/shared/types.ts';

const LEDGER_A_BODY = 'LEDGER-A-SLOW-BODY';
const LEDGER_B_BODY = 'LEDGER-B-FAST-BODY';
const LEDGER_FAST_BODY = 'LEDGER-FAST-BODY';
const LEDGER_BASE_ALPHA = 'LEDGER-BASE-ALPHA-BODY';
const LEDGER_BASE_BETA = 'LEDGER-BASE-BETA-BODY';

/** 轮询代理台账 spool 是否已经确认追平（无未确认记录、无未上报 gap）。 */
async function waitLedgerCaughtUp(h: Harness, pid: string, timeoutMs = 12_000): Promise<void> {
  await waitFor(
    async () => {
      const st = await h.proxyStatus(pid);
      return st.ledger?.state === 'caught-up' && st.ledger?.pending === 0 && st.ledger?.gaps === 0;
    },
    { timeoutMs, intervalMs: 40, label: `${pid} 台账确认追平` },
  );
}

export async function runLedgerSuite(h: Harness): Promise<void> {
  report.group('第四组：读取台账 HTTP 上报 / 持久化 / 断线溢出 / 重启补报 / 回执去重');

  // 开场：三台代理历史请求的台账都应已在发布器停机窗口之外追平。
  for (const pid of ['p1', 'p2', 'p3']) {
    await waitLedgerCaughtUp(h, pid, 10_000);
    report.ok(`${pid} 台账 spool 开场即追平`, true);
  }

  // 本组自包含的基线切版：让 p2/p3 持有可预测的 /alpha、/beta 路由与素材修订。
  await h.upstreamUpdate('ledger-alpha', { content: LEDGER_BASE_ALPHA });
  await h.upstreamUpdate('ledger-beta', { content: LEDGER_BASE_BETA });
  const l0 = await h.createRelease({
    name: 'L0 台账组基线路由（p2/p3）',
    targetVersion: 'v-ledger-base',
    routes: [
      { path: '/alpha', assetId: 'ledger-alpha', ttlSeconds: 300 },
      { path: '/beta', assetId: 'ledger-beta', ttlSeconds: 300 },
    ],
    batches: [['p2', 'p3']],
  });
  await waitReleaseStatus(h, l0.id, 'completed', 12_000);
  const l0ApplyVersion = (await h.getRelease(l0.id)).release.proxies.p2!.applyConfigVersion!;
  report.true('L0 基线发布完成且版本键可查', l0ApplyVersion.includes(l0.id) && l0ApplyVersion.includes('v-ledger-base'), l0ApplyVersion);

  // ============ 1. 跨切版慢请求归原接入版本；发布器按代理查到完整字段 ============
  await h.upstreamUpdate('ledger-a', { content: LEDGER_A_BODY, delayMs: 1_000 });
  await h.upstreamUpdate('ledger-b', { content: LEDGER_B_BODY });
  await h.upstreamUpdate('ledger-fast', { content: LEDGER_FAST_BODY });

  const l1Spec: ReleaseSpec = {
    name: 'L1 台账跨切版演练 A',
    targetVersion: 'v-ledger-a',
    routes: [
      { path: '/ledger-slow', assetId: 'ledger-a', ttlSeconds: 300 },
      { path: '/ledger-fast', assetId: 'ledger-fast', ttlSeconds: 300 },
    ],
    batches: [['p1']],
  };
  const l1 = await h.createRelease(l1Spec);
  await waitReleaseStatus(h, l1.id, 'completed', 12_000);
  const l1ApplyVersion = (await h.getRelease(l1.id)).release.proxies.p1!.applyConfigVersion!;
  report.true('L1 配置版本键携带发布单与标签', l1ApplyVersion.includes(l1.id) && l1ApplyVersion.includes('v-ledger-a'), l1ApplyVersion);

  // 快路径：MISS -> HIT，字段齐全。
  const fastMiss = await h.proxyGet('p1', '/ledger-fast');
  report.eq('台账组 /ledger-fast 首次 MISS', fastMiss.headers.get('x-cache-status'), 'MISS');
  report.eq('台账组 MISS 内容正确', await fastMiss.text(), LEDGER_FAST_BODY);
  report.eq('台账组 MISS 素材修订 revision=1', fastMiss.headers.get('x-cache-revision'), '1');
  report.eq('台账组 MISS 素材 id', fastMiss.headers.get('x-cache-asset'), 'ledger-fast');
  report.eq('台账组 MISS 接入版本属于 L1', fastMiss.headers.get('x-config-version'), l1ApplyVersion);
  const fastHit = await h.proxyGet('p1', '/ledger-fast');
  report.eq('台账组 /ledger-fast 第二次 HIT', fastHit.headers.get('x-cache-status'), 'HIT');
  report.eq('台账组 HIT 接入版本仍属于 L1', fastHit.headers.get('x-config-version'), l1ApplyVersion);

  // 慢回源请求先发出（上游延迟 1s），在其回源期间切到 L2（同路径改指 ledger-b）。
  const slowRequest = h.proxyGet('p1', '/ledger-slow');
  await sleep(250); // 确保请求已接入 p1 并发起慢回源
  const l2 = await h.createRelease({
    name: 'L2 台账跨切版演练 B',
    targetVersion: 'v-ledger-b',
    routes: [
      { path: '/ledger-slow', assetId: 'ledger-b', ttlSeconds: 300 },
      { path: '/ledger-fast', assetId: 'ledger-fast', ttlSeconds: 300 },
    ],
    batches: [['p1']],
  });
  await waitReleaseStatus(h, l2.id, 'completed', 12_000);

  const slowRes = await slowRequest;
  report.eq('切版后才完成的慢请求仍返回原接入素材 ledger-a', await slowRes.text(), LEDGER_A_BODY);
  report.true('慢请求响应头归属原接入版本 L1（不含 L2）',
    (slowRes.headers.get('x-config-version') ?? '') === l1ApplyVersion,
    `${slowRes.headers.get('x-config-version')} vs ${l1ApplyVersion}`);
  report.eq('慢请求素材为 ledger-a', slowRes.headers.get('x-cache-asset'), 'ledger-a');
  report.eq('慢请求结果如实标记 MISS（回源）', slowRes.headers.get('x-cache-status'), 'MISS');

  // 发布器侧必须能按代理查到这条慢请求台账，且记录的是原接入版本快照。
  await waitFor(
    async () => {
      const q = await h.publisherReads('p1', { limit: 5000 });
      return q.reads.some((r) => r.path === '/ledger-slow' && r.configVersion === l1ApplyVersion && r.cache === 'MISS');
    },
    { timeoutMs: 12_000, intervalMs: 50, label: '发布器台账出现跨切版慢请求' },
  );
  const q1 = await h.publisherReads('p1', { limit: 5000, order: 'asc' });
  const slowRec = q1.reads.find((r) => r.path === '/ledger-slow' && r.configVersion === l1ApplyVersion)!;
  report.true('发布器按代理查到跨切版慢请求记录', Boolean(slowRec), JSON.stringify(q1.reads.filter((r) => r.path === '/ledger-slow')));
  report.eq('台账慢记录的实际接入版本 = L1 版本键（不归 L2）', slowRec.configVersion, l1ApplyVersion);
  report.eq('台账慢记录携带接入标签 v-ledger-a', slowRec.targetVersion, 'v-ledger-a');
  report.eq('台账慢记录素材修订 revision=1', slowRec.revision, 1);
  report.eq('台账慢记录命中/回源结果为 MISS', slowRec.cache, 'MISS');
  report.eq('台账慢记录归属代理 p1', slowRec.proxyId, 'p1');
  report.eq('台账记录带稳定幂等 id（proxyId#seq）', slowRec.id, `p1#${slowRec.seq}`);
  report.true('台账记录带创建时间戳 atMs', typeof slowRec.atMs === 'number' && slowRec.atMs > 0);

  const fastMissRec = q1.reads.find((r) => r.path === '/ledger-fast' && r.cache === 'MISS' && r.configVersion === l1ApplyVersion);
  const fastHitRec = q1.reads.find((r) => r.path === '/ledger-fast' && r.cache === 'HIT' && r.configVersion === l1ApplyVersion);
  report.true('发布器台账保留 /ledger-fast 的 MISS 记录（含 revision=1）',
    Boolean(fastMissRec) && fastMissRec!.revision === 1 && fastMissRec!.assetId === 'ledger-fast');
  report.true('发布器台账保留 /ledger-fast 的 HIT 记录', Boolean(fastHitRec) && fastHitRec!.revision === 1);

  // 另一个查询入口 /admin/ledger?proxyId= 同样可用。
  const ledgerView: any = await (await fetch(`${h.publisherUrl}/admin/ledger?proxyId=p1&limit=5000`)).json();
  report.eq('/admin/ledger 视图返回同一批台账', ledgerView.total >= q1.total, true);
  report.true('/admin/ledger 视图包含慢请求原版本记录',
    (ledgerView.reads as any[]).some((r) => r.id === slowRec.id));

  // 确认追平且没有新请求时，代理不再上传明细：发布器 ingest 请求计数保持不变。
  await waitLedgerCaughtUp(h, 'p1');
  const statsIdle0 = (await h.publisherLedgerStats()).stats;
  await sleep(1_200); // 覆盖至少 4 个 250ms 兜底轮询
  const statsIdle1 = (await h.publisherLedgerStats()).stats;
  report.eq('追平且无新请求后不再产生台账明细上传 HTTP（ingestRequests 不变）',
    statsIdle1.ingestRequests, statsIdle0.ingestRequests);
  const p1Ledger = await h.proxyLedgerStatus('p1');
  report.eq('p1 台账状态为 caught-up、pending=0', p1Ledger.status.state, 'caught-up');

  // ============ 2. 代理离线 / 发布器重启后仍可按代理查询；代理重启补报状态 ============
  const t0 = Date.now();
  const p3a = await h.proxyGet('p3', '/alpha'); // 新素材 ledger-alpha：首次 MISS
  const p3b = await h.proxyGet('p3', '/alpha'); // 第二次 HIT
  const p3c = await h.proxyGet('p3', '/beta');  // 新素材 ledger-beta：MISS
  const p3Responses = [p3a, p3b, p3c];
  report.eq('p3 /alpha 首次回源 MISS（L0 新素材）', p3a.headers.get('x-cache-status'), 'MISS');
  report.eq('p3 /alpha 第二次 HIT', p3b.headers.get('x-cache-status'), 'HIT');
  report.eq('p3 /beta 首次回源成功（ledger-beta r1）', p3c.headers.get('x-cache-asset'), 'ledger-beta');
  report.eq('p3 /beta 结果为 MISS', p3c.headers.get('x-cache-status'), 'MISS');
  await waitLedgerCaughtUp(h, 'p3');

  const q3 = await h.publisherReads('p3', { limit: 5000, order: 'asc' });
  const newP3 = q3.reads.filter((r) => r.atMs >= t0 - 200);
  report.eq('本次 3 个请求的台账均已到达发布器', newP3.length, 3);
  report.eq('按 seq 排序路径为 /alpha,/alpha,/beta', newP3.map((r) => r.path), ['/alpha', '/alpha', '/beta']);
  report.eq('三条台账的命中/回源结果依次为 MISS/HIT/MISS', newP3.map((r) => r.cache), ['MISS', 'HIT', 'MISS']);
  for (let i = 0; i < 3; i++) {
    report.eq(`p3 第 ${i + 1} 条台账 cache 结果与响应头一致`, newP3[i]!.cache, p3Responses[i]!.headers.get('x-cache-status'));
  }
  const betaRec = newP3.find((r) => r.path === '/beta')!;
  report.eq('p3 /beta 台账记录 revision=1', betaRec.revision, 1);
  report.eq('p3 台账记录实际接入版本 = L0 版本键', betaRec.configVersion, l0ApplyVersion);
  report.eq('p3 台账记录接入标签 v-ledger-base', betaRec.targetVersion, 'v-ledger-base');

  // 代理停机（离线）：发布器中已持久化的台账仍可按代理查询。
  await h.stopProxy('p3');
  report.true('p3 已停机', !h.isProxyRunning('p3'));
  const q3Offline = await h.publisherReads('p3', { limit: 5000 });
  report.true('p3 离线后发布器仍能查到其 3 条新台账（按 id）',
    newP3.every((r) => q3Offline.reads.some((x) => x.id === r.id)));

  // 代理同目录重启：磁盘 spool 恢复，已确认记录不重传、不丢历史查询。
  await h.startProxy('p3');
  const p3StatusAfterRestart = await h.proxyStatus('p3');
  report.eq('p3 重启后台账 spool 仍为追平状态（无未确认残留）',
    p3StatusAfterRestart.ledger.pending, 0);

  // 发布器重启（同数据目录）：台账从 read-ledger.json 恢复，仍可查询。
  await h.stopPublisher();
  await h.startPublisher();
  const q3Reboot = await h.publisherReads('p3', { limit: 5000 });
  report.true('发布器重启后 p3 的 3 条台账仍在（持久化恢复）',
    newP3.every((r) => q3Reboot.reads.some((x) => x.id === r.id && x.configVersion === r.configVersion)));
  report.true('发布器重启后 p1 跨切版慢记录仍在',
    (await h.publisherReads('p1', { limit: 5000 })).reads.some((r) => r.id === slowRec.id));

  // ============ 3. 回执丢失导致重传：稳定 id 去重，只归档一次 ============
  // 3a. 直接把同一批次投递两次（模拟重传），第二次必须被识别为重复。
  const dupId = `p3#dedup-probe-${Date.now()}`;
  const probeRecord = {
    id: dupId, proxyId: 'p3', seq: 8_900_000 + Math.floor(Math.random() * 1000),
    atMs: Date.now(), at: new Date().toISOString(),
    path: '/__ledger/dedup-probe', assetId: null, cache: 'NO_ROUTE',
    revision: null, ageMs: 0, durationMs: 1, configVersion: 'dedup-probe', targetVersion: null,
  };
  const dupBody = { proxyId: 'p3', records: [probeRecord], gaps: [] };
  const dup1 = await postJson(`${h.publisherUrl}/control/reads`, dupBody);
  const dup2 = await postJson(`${h.publisherUrl}/control/reads`, dupBody);
  report.eq('首次投递：批次内重复数=0、归档=1', dup1.data.duplicates, 0);
  report.eq('重传同一批次：服务端识别 duplicates=1', dup2.data.duplicates, 1);
  const dupQuery = await h.publisherReads('p3', { limit: 5000 });
  report.eq('同一稳定 id 在发布器只归档一次', dupQuery.reads.filter((r) => r.id === dupId).length, 1);

  // 3a-2. 兼容只带 ReadRecord 字段（无 id/seq）的上报端：相同载荷重传仍按内容键去重。
  const bareRecord = {
    at: '2026-01-01T00:00:00.000Z', path: '/__ledger/bare-probe', assetId: null,
    cache: 'NO_ROUTE', revision: null, ageMs: 0, durationMs: 7, configVersion: 'bare-probe',
  };
  const bareBody = { proxyId: 'p3', records: [bareRecord] };
  const bare1 = await postJson(`${h.publisherUrl}/control/reads`, bareBody);
  const bare2 = await postJson(`${h.publisherUrl}/control/reads`, bareBody);
  report.eq('无 id 批次首次归档 1 条', bare1.data.recordsArchived, 1);
  report.eq('无 id 相同载荷重传识别为重复', bare2.data.duplicates, 1);
  const bareQuery = await h.publisherReads('p3', { limit: 5000 });
  report.eq('无 id 记录重传后仍只有一份（内容幂等键）',
    bareQuery.reads.filter((r) => r.path === '/__ledger/bare-probe').length, 1);

  // 3b. 端到端：武装“丢弃下一个回执”故障 -> 真实代理批次已归档但连接被销毁 ->
  //     代理保留记录并重传 -> 发布器去重，记录始终只有一份且代理最终追平。
  await waitLedgerCaughtUp(h, 'p3');
  const statsBefore = (await h.publisherLedgerStats()).stats;
  const p3DupBefore = statsBefore.perProxy['p3']?.duplicates ?? 0;
  const seqBefore = (await h.proxyStatus('p3')).ledger.lastSeq as number;
  await h.armLedgerAckFault(1);

  const faultRead = await h.proxyGet('p3', '/alpha');
  report.eq('故障窗口内 p3 业务请求仍正常返回 200', faultRead.status, 200);
  const faultId = `p3#${seqBefore + 1}`;

  await waitFor(
    async () => (await h.publisherReads('p3', { limit: 5000 })).reads.some((r) => r.id === faultId),
    { timeoutMs: 10_000, intervalMs: 40, label: '故障批次先被归档（回执丢失）' },
  );
  // 代理重传并收到 200 后，spool 清空。
  await waitFor(
    async () => (await h.proxyStatus('p3')).ledger.pending === 0,
    { timeoutMs: 12_000, intervalMs: 40, label: '回执丢失后代理重传追平' },
  );
  const faultQuery = await h.publisherReads('p3', { limit: 5000 });
  report.eq('回执丢失引发的重传后，该记录在发布器仍只归档一次',
    faultQuery.reads.filter((r) => r.id === faultId).length, 1);
  const statsAfter = (await h.publisherLedgerStats()).stats;
  report.true('重传被发布器计为 p3 重复归档（duplicates 增长）',
    (statsAfter.perProxy['p3']?.duplicates ?? 0) >= p3DupBefore + 1,
    `before=${p3DupBefore} after=${statsAfter.perProxy['p3']?.duplicates ?? 0}`);
  await postJson(`${h.publisherUrl}/__test/ledger-fault`, { clear: true }).catch(() => undefined);

  // ============ 4. 断线溢出：磁盘只留最近 300 条未确认；gap 区间恢复后可查；重启补报 ============
  await waitLedgerCaughtUp(h, 'p2');
  const p2Before = await h.proxyStatus('p2');
  const seqStart = p2Before.ledger.nextSeq as number; // 溢出批次第一条记录将使用的 seq
  const droppedBefore = p2Before.ledger.droppedTotal as number;
  report.eq('溢出演练前 p2 无未确认记录', p2Before.ledger.pending, 0);

  // 发布器停机：代理继续处理素材请求（p2 仍按 L0/v-ledger-base 配置与磁盘缓存服务 /alpha）。
  await h.stopPublisher();

  const OVERFLOW_N = 360; // > 300：必然挤出最旧 60 条
  let okStatuses = 0;
  for (let i = 0; i < OVERFLOW_N; i++) {
    const r = await h.proxyGet('p2', '/alpha');
    if (r.status === 200) okStatuses += 1;
  }
  report.eq('发布器停机期间 p2 连续 360 个请求全部正常服务', okStatuses, OVERFLOW_N);

  // 磁盘 spool 经防抖落盘；轮询文件直到上限生效（文件可能在首次轮询时还未写出）。
  await waitFor(
    () => {
      try {
        return h.readProxySpool('p2').pending.length === 300;
      } catch {
        return false;
      }
    },
    { timeoutMs: 8_000, intervalMs: 30, label: 'p2 磁盘 spool 收敛到 300 条上限' },
  );
  const spoolOverflow = h.readProxySpool('p2');
  report.eq('磁盘只保留最近 300 条未确认记录', spoolOverflow.pending.length, 300);
  report.eq('超出上限的 60 条被挤出（droppedTotal 增量）', spoolOverflow.droppedTotal - droppedBefore, 60);
  report.ok('溢出产生 1 个连续丢失区间标记', spoolOverflow.gaps.length === 1, JSON.stringify(spoolOverflow.gaps));
  const gapLocal = spoolOverflow.gaps[0]!;
  report.eq('丢失区间首 seq = 批次起点', gapLocal.firstSeq, seqStart);
  report.eq('丢失区间尾 seq = 起点+59', gapLocal.lastSeq, seqStart + 59);
  report.ok('gap.lostCount=60 且原因 spool-overflow',
    gapLocal.lostCount === 60 && gapLocal.reason === 'spool-overflow', JSON.stringify(gapLocal));
  report.eq('幸存最旧记录 seq = 起点+60', spoolOverflow.pending[0]!.seq, seqStart + 60);
  report.eq('幸存最新记录 seq = 起点+359', spoolOverflow.pending[299]!.seq, seqStart + 359);
  report.eq('spool 上限常量为 300', p2Before.ledger.maxPending, 300);

  // 代理进程重启（同一 cache-dir / id），发布器仍停机：尚存 300 条与 gap 从磁盘恢复。
  await h.restartProxy('p2');
  const p2Restart = await h.proxyStatus('p2');
  report.eq('p2 重启后从磁盘恢复 300 条未确认记录', p2Restart.ledger.pending, 300);
  report.eq('p2 重启后溢出 gap 标记一并恢复', p2Restart.ledger.gaps, 1);
  const spoolAfterProxyRestart = h.readProxySpool('p2');
  report.eq('代理重启后幸存序号区间不变（首/尾）',
    [spoolAfterProxyRestart.pending[0]!.seq, spoolAfterProxyRestart.pending[299]!.seq],
    [seqStart + 60, seqStart + 359]);

  // 发布器恢复：代理补报尚存记录与 gap。
  await h.startPublisher();
  const newestId = spoolOverflow.pending[299]!.id;
  await waitFor(
    async () => (await h.publisherReads('p2', { limit: 5000 })).reads.some((r) => r.id === newestId),
    { timeoutMs: 20_000, intervalMs: 50, label: 'p2 溢出幸存台账恢复同步到发布器' },
  );
  const q2 = await h.publisherReads('p2', { limit: 5000, order: 'asc' });
  const surviving = q2.reads.filter((r) => r.seq >= seqStart + 60 && r.seq <= seqStart + 359);
  report.eq('恢复同步后 300 条幸存记录全部可在发布器按代理查询', surviving.length, 300);
  report.eq('300 条序号唯一（无重复归档）', new Set(surviving.map((r) => r.id)).size, 300);
  for (const s of [seqStart + 60, seqStart + 200, seqStart + 359]) {
    report.true(`幸存 seq=${s} 已归档`, q2.reads.some((r) => r.seq === s));
  }
  const gapPub = q2.gaps.find((g) => g.firstSeq === seqStart && g.lastSeq === seqStart + 59);
  report.true('溢出丢失的区间（gap）恢复同步后可在发布器查询', Boolean(gapPub), JSON.stringify(q2.gaps));
  report.eq('发布器侧 gap 丢失条数=60', gapPub?.lostCount, 60);
  report.eq('发布器侧 gap 归属 p2', gapPub?.proxyId, 'p2');

  // 字段保真：发布器记录与代理磁盘 spool 中的最后一条逐字段一致（含接入版本/修订/结果）。
  const lastSpool = spoolOverflow.pending[299]!;
  const lastPub = q2.reads.find((r) => r.id === lastSpool.id)!;
  report.eq('溢出台账末条 path 一致', lastPub.path, lastSpool.path);
  report.eq('溢出台账末条 命中/回源结果一致', lastPub.cache, lastSpool.cache);
  report.eq('溢出台账末条 素材修订一致', lastPub.revision, lastSpool.revision);
  report.eq('溢出台账末条 实际接入版本一致', lastPub.configVersion, lastSpool.configVersion);
  report.eq('溢出台账末条 接入版本就是 L0 基线版本键', lastPub.configVersion, l0ApplyVersion);
  report.eq('溢出台账末条 接入标签 v-ledger-base', lastPub.targetVersion, 'v-ledger-base');
  report.true('溢出台账末条素材为 ledger-alpha、revision=1（360 读中首条 MISS 后均 HIT）',
    lastPub.assetId === 'ledger-alpha' && lastPub.revision === 1,
    `${lastPub.assetId} rev=${lastPub.revision} cache=${lastPub.cache}`);

  // 补报确认追平后代理 spool 清空（gap 已交付）；内存状态立即清空，磁盘防抖落盘稍后收敛。
  await waitLedgerCaughtUp(h, 'p2', 12_000);
  await waitFor(
    () => {
      try {
        const s = h.readProxySpool('p2');
        return s.pending.length === 0 && s.gaps.length === 0;
      } catch {
        return false;
      }
    },
    { timeoutMs: 5_000, intervalMs: 30, label: 'p2 spool 文件清空落盘' },
  );
  const spoolSynced = h.readProxySpool('p2');
  report.eq('p2 补报确认后磁盘未确认 spool 清空', spoolSynced.pending.length, 0);
  report.eq('p2 补报确认后本地 gap 队列清空（发布器已持久化）', spoolSynced.gaps.length, 0);

  // 发布器再次重启：300 条明细与 gap 从磁盘恢复，仍可按 p2 查询。
  await h.stopPublisher();
  await h.startPublisher();
  const q2Reboot = await h.publisherReads('p2', { limit: 5000 });
  const survivingReboot = q2Reboot.reads.filter((r) => r.seq >= seqStart + 60 && r.seq <= seqStart + 359);
  report.eq('发布器重启后溢出幸存 300 条仍可查询', survivingReboot.length, 300);
  report.true('发布器重启后溢出 gap 区间仍可查询',
    q2Reboot.gaps.some((g) => g.firstSeq === seqStart && g.lastSeq === seqStart + 59));
  report.true('发布器重启后末条记录仍在', q2Reboot.reads.some((r) => r.id === newestId));

  // ============ 5. 维护者 CLI 可按代理查询持久化台账 ============
  const cli = await h.runCli(['reads', '--proxy', 'p1', '--limit', '8', '--publisher', h.publisherUrl]);
  report.eq('CLI reads 退出码 0', cli.code, 0);
  report.true('CLI reads 输出包含代理 id 与跨切版 L1 接入版本',
    cli.stdout.includes('p1') && cli.stdout.includes(l1.id), cli.stdout.slice(0, 600));
  report.true('CLI reads 输出包含台账结果列（MISS/HIT）',
    /MISS|HIT/.test(cli.stdout), cli.stdout.slice(0, 600));
}
