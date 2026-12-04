import { report } from '../assert.ts';
import { Harness, getJson, postJson, sleep, waitReleaseStatus } from '../harness.ts';
import { waitFor } from '../../src/shared/util.ts';
import { INVALIDATION_BATCH_LIMIT } from '../../src/shared/types.ts';
import type {
  HeartbeatRequest,
  HeartbeatResponse,
  InvalidationRecord,
  ReleaseSpec,
} from '../../src/shared/types.ts';

const GATE_ASSET = 'gate-asset';
const GATE_BODY_V1 = 'GATE-ASSET-V1';
const GATE_BODY_V2 = 'GATE-ASSET-V2';

/** 直接以“伪代理”身份发一次心跳，绕过真实代理进程验证协议批次语义。 */
async function probeHeartbeat(
  h: Harness,
  proxyId: string,
  ack: number,
): Promise<{ status: number; data: HeartbeatResponse }> {
  const hb: HeartbeatRequest = {
    proxyId,
    pid: process.pid,
    port: 0,
    baseUrl: 'http://127.0.0.1:0',
    applied: { configVersion: 'empty', routes: [] },
    cache: { entries: [], invalidations: {} },
    stats: { hits: 0, misses: 0, stale: 0, errors: 0, noRoute: 0, gated: 0 },
    uptimeMs: 0,
    invalidationAck: ack,
  };
  const r = await postJson<HeartbeatResponse>(`${h.publisherUrl}/control/heartbeat`, hb);
  return { status: r.status, data: r.data };
}

async function createManyInvalidations(h: Harness, prefix: string, count: number): Promise<InvalidationRecord[]> {
  const recs: InvalidationRecord[] = [];
  for (let i = 0; i < count; i += 1) {
    recs.push(await h.invalidate(`${prefix}-${i}`, `bulk-${i}`));
  }
  return recs;
}

async function waitProxyPrimed(h: Harness, id: string, timeoutMs = 15_000): Promise<any> {
  await waitFor(
    async () => (await h.proxyStatus(id)).primed === true,
    { timeoutMs, intervalMs: 30, label: `${id} 启动闸门打开` },
  );
  return h.proxyStatus(id);
}

async function waitProxyAck(h: Harness, id: string, expected: number, timeoutMs = 20_000): Promise<any> {
  await waitFor(
    async () => {
      const s = await h.proxyStatus(id);
      // 同时要求无遗留批次：避开某轮“水位已落盘、计数/闸门尚未提交”的读取窗口。
      return s.invalidationAck >= expected && s.catchUpPending === false;
    },
    { timeoutMs, intervalMs: 40, label: `${id} 失效游标追到 ${expected} 且补账无遗留` },
  );
  return h.proxyStatus(id);
}

export async function runBoundedSyncSuite(h: Harness): Promise<void> {
  report.group('第四组：有界心跳补账（64 条/轮、每素材每轮最后一次、游标续补、启动闸门）');

  const historyAtStart = (await h.listInvalidations()).length;

  // ============ 1. 协议层：单轮最多 64 条，且只下发游标之后的记录 ============
  const epochBeforeBulk = (await h.listInvalidations()).at(-1)?.epoch ?? 0;
  const bulkRecs = await createManyInvalidations(h, 'bulk', 70); // 70 个不同素材各 1 次
  {
    const first = await probeHeartbeat(h, 'probe-bulk', epochBeforeBulk);
    report.eq('补账首轮最多下发 64 条失效', first.data.invalidations.length, INVALIDATION_BATCH_LIMIT);
    report.eq('首轮 hasMore=true（还有剩余批次）', first.data.hasMoreInvalidations, true);
    report.eq('首轮按 epoch 升序从最早记录开始', first.data.invalidations[0]!.epoch, bulkRecs[0]!.epoch);
    report.eq('首轮末尾是第 64 条记录', first.data.invalidations[63]!.epoch, bulkRecs[63]!.epoch);

    const ackAfterFirst = first.data.invalidations[63]!.epoch;
    const second = await probeHeartbeat(h, 'probe-bulk', ackAfterFirst);
    report.eq('第二轮只下发剩余 6 条', second.data.invalidations.length, 6);
    report.eq('第二轮 hasMore=false（已经追平）', second.data.hasMoreInvalidations, false);
    report.eq('第二轮记录接续首轮之后', second.data.invalidations[0]!.epoch, bulkRecs[64]!.epoch);

    const caughtUpAck = bulkRecs[bulkRecs.length - 1]!.epoch;
    const steady = await probeHeartbeat(h, 'probe-bulk', caughtUpAck);
    report.eq('追平后心跳失效数组为空（负载不随历史增长）', steady.data.invalidations.length, 0);
    report.eq('追平后 hasMore=false', steady.data.hasMoreInvalidations, false);

    // 再新增一条失效：追平代理只收到这一条，而不是全量历史。
    const oneMore = await h.invalidate('bulk-late', 'late-after-caught-up');
    const late = await probeHeartbeat(h, 'probe-bulk', caughtUpAck);
    report.eq('新失效只下发增量 1 条（历史已有数百条也不重发）', late.data.invalidations.length, 1);
    report.eq('增量记录就是新边界', late.data.invalidations[0]!.epoch, oneMore.epoch);
    report.eq('增量轮次 hasMore=false', late.data.hasMoreInvalidations, false);
  }

  // ============ 2. 同一素材重复失效：每轮只下发截至轮开始的最后一次 ============
  {
    const beforeDup = (await h.listInvalidations()).at(-1)?.epoch ?? 0;
    // 64 个填充素材 + 同一素材 3 次失效 + 另 1 个素材 => 去重后共 66 个素材，必然跨两轮。
    await createManyInvalidations(h, 'dupfill', 64);
    const dup1 = await h.invalidate('dup-asset', 'dup-1');
    const dup2 = await h.invalidate('dup-asset', 'dup-2');
    const dup3 = await h.invalidate('dup-asset', 'dup-3');
    const other = await h.invalidate('dup-other', 'dup-other-1');

    const round1 = await probeHeartbeat(h, 'probe-dup', beforeDup);
    report.eq('素材数超过 64 时首轮截断为 64 条', round1.data.invalidations.length, 64);
    report.eq('首轮 hasMore=true（剩余素材留到后续轮次）', round1.data.hasMoreInvalidations, true);
    report.eq('首轮只包含 64 个填充素材（重复失效素材尚未轮到）',
      round1.data.invalidations.every((r) => r.assetId.startsWith('dupfill-')), true);

    const ackRound1 = round1.data.invalidations[63]!.epoch;
    const round2 = await probeHeartbeat(h, 'probe-dup', ackRound1);
    const dupRecords = round2.data.invalidations.filter((r) => r.assetId === 'dup-asset');
    report.eq('同一素材跨轮补账时仍只下发 1 条（最后一次失效）', dupRecords.length, 1);
    report.eq('下发的是截至轮开始该素材的最后一次失效 dup-3', dupRecords[0]!.epoch, dup3.epoch);
    report.true('更早的 dup-1/dup-2 永不下发（边界效果已被 dup-3 覆盖）',
      !round2.data.invalidations.some((r) => r.epoch === dup1.epoch || r.epoch === dup2.epoch));
    report.eq('其他素材的失效正常同批下发', round2.data.invalidations.some((r) => r.epoch === other.epoch), true);
    report.eq('第二轮去重后只剩 2 个素材 -> 2 条', round2.data.invalidations.length, 2);
    report.eq('第二轮 hasMore=false', round2.data.hasMoreInvalidations, false);

    // 代理把水位落实到 dup3 后再心跳：游标跳过 dup-1/dup-2（它们已被最后一次失效覆盖）。
    const round3 = await probeHeartbeat(h, 'probe-dup', dup3.epoch);
    report.eq('水位越过最后一次失效后，同素材更早失效不再补发',
      round3.data.invalidations.some((r) => r.assetId === 'dup-asset'), false);
    report.true('dup-1/dup-2 仍永不下发',
      !round3.data.invalidations.some((r) => r.epoch === dup1.epoch || r.epoch === dup2.epoch));

    // 把 round2 收到的最后一条（other，epoch 最大）也确认后，批次彻底为空。
    const ackAll = round2.data.invalidations.map((r) => r.epoch).reduce((a, b) => Math.max(a, b));
    const round4 = await probeHeartbeat(h, 'probe-dup', Math.max(ackAll, dup3.epoch));
    report.eq('全部确认后心跳为空批次（历史再长也不重发）', round4.data.invalidations.length, 0);
    report.eq('全部确认后 hasMore=false', round4.data.hasMoreInvalidations, false);

    const fullHistory = await h.listInvalidations();
    report.eq('完整失效历史保留同一素材的全部重复失效（3 条都在）',
      fullHistory.filter((r) => r.assetId === 'dup-asset').length, 3);
    report.eq('重复失效的素材内序号 seq 依次为 1/2/3',
      fullHistory.filter((r) => r.assetId === 'dup-asset').map((r) => r.seq), [1, 2, 3]);
    report.eq('完整历史按 epoch 严格单调递增',
      fullHistory.every((r, i) => i === 0 || r.epoch > fullHistory[i - 1]!.epoch), true);
  }

  // ============ 3. 真实代理冷启动补账：多轮追平，处理量有界且可观测 ============
  {
    const backlog = await createManyInvalidations(h, 'cold', 130); // 130 个不同素材
    const targetAck = backlog[backlog.length - 1]!.epoch;
    // 新代理 ack=0，要补的是此刻全部历史；期望处理条数 = 历史中不同素材数（每素材只发最后一次）。
    const historyAtProxyStart = await h.listInvalidations();
    const expectedReceived = new Set(historyAtProxyStart.map((r) => r.assetId)).size;
    const expectedRounds = Math.ceil(expectedReceived / INVALIDATION_BATCH_LIMIT);

    await h.startProxy('p4', { pollMs: 40 });
    const st = await waitProxyAck(h, 'p4', targetAck);
    report.eq('冷启动代理最终游标追平最后一条失效', st.invalidationAck, targetAck);
    report.eq(`补账轮次等于 ceil(不同素材数 ${expectedReceived}/64)=${expectedRounds}`,
      st.catchUpRounds, expectedRounds);
    report.eq('累计处理条数等于去重后的素材数（同素材重复失效只处理最后一次）',
      st.invalidationsReceived, expectedReceived);
    report.true('每轮处理量都不超过 64（由轮次与总量反推）',
      st.invalidationsReceived <= st.catchUpRounds * INVALIDATION_BATCH_LIMIT
        && st.invalidationsReceived > (st.catchUpRounds - 1) * INVALIDATION_BATCH_LIMIT);
    report.eq('追平后 catchUpPending=false', st.catchUpPending, false);
    report.eq('追平后状态显示启动闸门已打开', st.primed, true);

    // 稳态：继续等几个对账周期，处理计数与游标都不再增长（无新失效时）。
    const ackBefore = st.invalidationAck;
    const receivedBefore = st.invalidationsReceived;
    const roundsBefore = st.catchUpRounds;
    await sleep(400);
    const st2 = await h.proxyStatus('p4');
    report.eq('稳态下失效游标不再变化', st2.invalidationAck, ackBefore);
    report.eq('稳态下代理处理的失效记录数不再增长', st2.invalidationsReceived, receivedBefore);
    report.eq('稳态下补账轮次不再增长', st2.catchUpRounds, roundsBefore);

    // 磁盘元数据里的水位与上报游标一致（确认进度来自持久化水位）。
    const meta = h.readRunJson(['data', 'proxy-p4', 'cache-meta.json']);
    const maxWatermark = Math.max(0, ...Object.values(meta.invalidations as Record<string, number>));
    report.eq('代理磁盘水位最大值等于上报确认游标', maxWatermark, ackBefore);
  }

  // ============ 4. 发布器重启：从已确认进度续补，不重发已确认记录 ============
  {
    const backlog = await createManyInvalidations(h, 'restart', 100);
    const finalEpoch = backlog[backlog.length - 1]!.epoch;
    await h.startProxy('p6', { pollMs: 40 });
    await waitProxyAck(h, 'p6', finalEpoch);
    const before = await h.proxyStatus('p6');
    report.true('重启发布器前 p6 已追平', before.invalidationAck >= finalEpoch);

    await h.stopPublisher();
    await h.startPublisher();
    // 发布器重启后代理心跳重建登记，继续对账。
    await waitFor(
      async () => {
        const proxies = await h.listProxies();
        return proxies.some((p) => p.proxyId === 'p6' && p.online);
      },
      { timeoutMs: 15_000, intervalMs: 40, label: '发布器重启后 p6 重新登记上线' },
    );
    const after = await h.proxyStatus('p6');
    report.eq('发布器重启后代理游标保持（进度不回退）', after.invalidationAck, before.invalidationAck);
    report.eq('已确认记录不重发：累计处理条数不增加', after.invalidationsReceived, before.invalidationsReceived);
    report.eq('发布器重启后补账轮次不增加', after.catchUpRounds, before.catchUpRounds);

    const stateResp = await getJson<{ state: { invalidationAcks: Record<string, number> } }>(
      `${h.publisherUrl}/admin/state`,
    );
    report.eq('发布器持久化了 p6 的确认游标（重启后仍可观测）',
      stateResp.data.state.invalidationAcks.p6, before.invalidationAck);
    report.eq('完整失效历史在发布器重启后条数不变（只追加不裁剪）',
      (await h.listInvalidations()).length >= historyAtStart + 70 + 4 + 130 + 100, true);

    // 重启后再产生新失效，仍按增量正常补到 p6。
    const fresh = await h.invalidate('restart-late', 'after-publisher-restart');
    const st3 = await waitProxyAck(h, 'p6', fresh.epoch);
    report.eq('发布器重启后的新失效按增量补到代理', st3.invalidationAck, fresh.epoch);
  }

  // ============ 4b. 代理在补账中途重启：从磁盘已确认水位续补，已确认记录不重发 ============
  {
    // 足够大的待补历史：全新代理（ack=0）要补全部历史，必然需要很多轮，中途窗口稳定可截。
    await createManyInvalidations(h, 'midrestart', 300);
    const finalEpoch = (await h.listInvalidations()).at(-1)!.epoch;
    const cacheDir = h.dir('data', 'proxy-mr');
    await h.startProxyWith('p7', h.publisherUrl, cacheDir, { pollMs: 40 });

    // 等到至少完成一轮且仍有遗留（闸门未开、尚未追平），立刻杀掉。
    await waitFor(
      async () => {
        const s = await h.proxyStatus('p7');
        return s.catchUpRounds >= 1 && s.catchUpPending === true;
      },
      { timeoutMs: 10_000, intervalMs: 20, label: 'p7 完成至少一轮且仍在补账' },
    );
    const mid = await h.proxyStatus('p7');
    report.true('补账中途重启前已落实至少 1 轮（≥64 条水位）',
      mid.catchUpRounds >= 1 && mid.invalidationAck >= 64,
      `rounds=${mid.catchUpRounds} ack=${mid.invalidationAck}`);
    report.true('中途重启前确实尚未追平（闸门仍关着）',
      mid.invalidationAck < finalEpoch && mid.primed === false);
    const diskMeta = h.readRunJson(['data', 'proxy-mr', 'cache-meta.json']);
    const diskMaxBefore = Math.max(0, ...Object.values(diskMeta.invalidations as Record<string, number>));
    report.eq('重启前已确认进度已持久化在磁盘水位中', diskMaxBefore, mid.invalidationAck);

    // 同一缓存目录重启：内存计数归零，水位从磁盘恢复，发布器按磁盘游标续补。
    await h.stopProxy('p7');
    await h.startProxyWith('p7', h.publisherUrl, cacheDir, { pollMs: 40 });
    const done = await waitProxyAck(h, 'p7', finalEpoch);
    report.eq('重启后游标从磁盘水位恢复并最终追平', done.invalidationAck, finalEpoch);

    // 发布器只应下发 epoch 大于磁盘水位的记录；按素材去重后的数量即代理重启后的处理量。
    const pendingAfterRestart = new Set(
      (await h.listInvalidations())
        .filter((r) => r.epoch > diskMaxBefore)
        .map((r) => r.assetId),
    ).size;
    report.eq('重启后只处理磁盘水位之后的记录（重启前已确认的记录不重发）',
      done.invalidationsReceived, pendingAfterRestart);
    report.true('重启后处理量明显小于从头补账总量',
      done.invalidationsReceived < diskMaxBefore + pendingAfterRestart);
    report.eq('追平后闸门才打开', done.primed, true);
    report.eq('追平后无遗留批次', done.catchUpPending, false);
  }

  // ============ 5. 代理重启 + 启动闸门：未核实前不命中磁盘旧缓存，补齐后失效回源/有效复用 ============
  {
    // 给专用代理 p5 一份路由并预热缓存。
    await h.upstreamUpdate(GATE_ASSET, { content: GATE_BODY_V1 });
    const gateSpec: ReleaseSpec = {
      name: 'GATE 启动闸门验证配置',
      targetVersion: 'v-gate',
      routes: [{ path: '/gate', assetId: GATE_ASSET, ttlSeconds: 600 }],
      batches: [['p5']],
    };
    const gateRel = await h.createRelease(gateSpec);
    const gateCacheDir = h.dir('data', 'proxy-p5-gate');
    await h.startProxyWith('p5', h.publisherUrl, gateCacheDir, { pollMs: 40 });
    const primed = await waitProxyPrimed(h, 'p5');
    report.eq('p5 正常启动后闸门打开', primed.primed, true);

    const warm = await h.proxyGet('p5', '/gate');
    report.eq('p5 首次读取回源 MISS', warm.headers.get('x-cache-status'), 'MISS');
    const hit = await h.proxyGet('p5', '/gate');
    report.eq('p5 第二次读取 HIT（磁盘缓存建立）', hit.headers.get('x-cache-status'), 'HIT');
    const metaBefore = h.readRunJson(['data', 'proxy-p5-gate', 'cache-meta.json']);
    report.true('p5 磁盘上确有 gate-asset 缓存条目', Boolean(metaBefore.entries[GATE_ASSET]));

    // 上游更新 + 在 p5 停机期间确认失效边界。
    await h.stopProxy('p5');
    await h.upstreamUpdate(GATE_ASSET, { content: GATE_BODY_V2 });
    const gateInv = await h.invalidate(GATE_ASSET, 'gate-boundary-while-offline');
    report.true('停机期间失效边界已在发布器持久化', gateInv.epoch > 0);

    // 5a. 先指向一个不可达的发布器启动：进程能起、管理面可观测，但业务请求被闸门拒绝。
    const deadPublisher = 'http://127.0.0.1:1';
    await h.startProxyWith('p5', deadPublisher, gateCacheDir, { pollMs: 200 });
    // 健康检查本身可用（管理面不拦截），但 primed 始终为 false。
    const health = await getJson<{ primed: boolean }>(`${h.proxyUrl('p5')}/__proxy/healthz`);
    report.eq('发布器不可达时代理进程仍启动且健康检查可观测', health.status, 200);
    report.eq('未完成首次对账前 primed=false', health.data.primed, false);
    const gated = await h.proxyGet('p5', '/gate');
    report.eq('闸门未开时业务请求被拒绝（503）而不是命中未核实旧缓存', gated.status, 503);
    report.eq('拒绝响应显式标注 primed=false', gated.headers.get('x-proxy-primed'), 'false');
    const gatedStatus = await h.proxyStatus('p5');
    report.eq('被闸门拒绝的请求计入 stats.gated', gatedStatus.stats.gated >= 1, true);
    report.eq('闸门未开时磁盘旧缓存条目仍在但不会被服务',
      Boolean(h.readRunJson(['data', 'proxy-p5-gate', 'cache-meta.json']).entries[GATE_ASSET]), true);

    // 5b. 用正确的发布器地址重启同一缓存目录：先补完全部失效批次，再开闸门放流量。
    // 此时发布器已有数百条失效历史，gate 边界排在最后，代理要分多轮补完才会开闸。
    await h.stopProxy('p5');
    await h.startProxyWith('p5', h.publisherUrl, gateCacheDir, { pollMs: 40 });
    const caught = await waitProxyPrimed(h, 'p5', 20_000);
    report.eq('补账全部追平后闸门才打开（补齐前不命中未核实缓存）', caught.primed, true);
    report.eq('开闸时失效水位必然已到达停机期间的边界', caught.invalidations[GATE_ASSET], gateInv.epoch);
    report.eq('开闸时旧缓存已按边界清除',
      (caught.cacheEntries as Array<{ assetId: string }>).some((e) => e.assetId === GATE_ASSET), false);

    const miss = await h.proxyGet('p5', '/gate');
    report.eq('补齐后失效素材强制回源 MISS', miss.headers.get('x-cache-status'), 'MISS');
    report.eq('回源拿到边界之后的新内容', await miss.text(), GATE_BODY_V2);
    const hit2 = await h.proxyGet('p5', '/gate');
    report.eq('回源后的新副本正常缓存 HIT（有效缓存继续复用）', hit2.headers.get('x-cache-status'), 'HIT');

    // 5c. 再重启一次（无新失效）：闸门打开后有效期内的缓存继续 HIT。
    await h.stopProxy('p5');
    await h.startProxyWith('p5', h.publisherUrl, gateCacheDir, { pollMs: 40 });
    await waitProxyPrimed(h, 'p5');
    const reuse = await h.proxyGet('p5', '/gate');
    report.eq('再次重启后有效缓存继续 HIT', reuse.headers.get('x-cache-status'), 'HIT');
    report.eq('复用的是边界之后的新内容', await reuse.text(), GATE_BODY_V2);

    // p5 重新连回发布器后，闸门验证发布单的 apply 命令才会被执行并推进到完成。
    const finalRel = await waitReleaseStatus(h, gateRel.id, 'completed', 15_000);
    report.eq('闸门验证发布单在代理重新上线后完成', finalRel.status, 'completed');
  }

  // ============ 6. 稳态总览：历史很长时心跳双向失效负载恒为空增量 ============
  {
    const totalHistory = (await h.listInvalidations()).length;
    const freshProbe = await probeHeartbeat(h, 'probe-steady', Number.MAX_SAFE_INTEGER);
    report.eq(`完整失效历史已累积 ${totalHistory} 条，追平游标下心跳仍下发 0 条`,
      freshProbe.data.invalidations.length, 0);
    report.eq('超上游标心跳 hasMore=false', freshProbe.data.hasMoreInvalidations, false);

    // 真实在线代理 p1 也处于稳态：它的处理计数在一个观测窗口内保持不变。
    const p1a = await h.proxyStatus('p1');
    await sleep(300);
    const p1b = await h.proxyStatus('p1');
    report.eq('在线代理稳态心跳处理失效数不增长', p1b.invalidationsReceived, p1a.invalidationsReceived);
    report.eq('在线代理稳态补账轮次不增长', p1b.catchUpRounds, p1a.catchUpRounds);
    report.eq('在线代理稳态游标不回退', p1b.invalidationAck >= p1a.invalidationAck, true);
  }
}
