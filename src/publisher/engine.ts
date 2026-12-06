import type {
  AppliedConfig,
  ControlCommand,
  HeartbeatRequest,
  HeartbeatResponse,
  InvalidationRecord,
  PreheatItem,
  ProxyCacheReport,
  ProxyRegistryEntry,
  ProxyReleaseState,
  ReleaseRecord,
  ReleaseSpec,
  RouteSpec,
} from '../shared/types.ts';
import { applyConfigVersion, preheatItems } from '../shared/util.ts';

/** 带 HTTP 状态码的业务错误，由 HTTP 层转成响应。 */
export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

const ACTIVE_STATUSES = new Set(['running', 'paused', 'rolling_back']);

/**
 * 预热就绪心跳的保鲜窗口：发布器只在最近一次心跳新鲜时信任其预热进度。
 * 代理正常 poll 间隔（默认 200ms、测试 40ms）远小于该值；离线代理不会被当成已就绪。
 */
const PREHEAT_FRESH_MS = 10_000;

function validateSpec(spec: ReleaseSpec): void {
  if (!spec || typeof spec !== 'object') throw new ApiError(400, '请求体必须是发布规格 JSON');
  if (typeof spec.targetVersion !== 'string' || !spec.targetVersion.trim()) {
    throw new ApiError(400, 'targetVersion 不能为空');
  }
  if (!Array.isArray(spec.routes) || spec.routes.length === 0) {
    throw new ApiError(400, 'routes 至少包含一条路由');
  }
  const seenPaths = new Set<string>();
  for (const r of spec.routes as RouteSpec[]) {
    if (typeof r.path !== 'string' || !r.path.startsWith('/')) {
      throw new ApiError(400, `路由路径非法: ${JSON.stringify(r?.path)}`);
    }
    if (seenPaths.has(r.path)) throw new ApiError(400, `路由路径重复: ${r.path}`);
    seenPaths.add(r.path);
    if (typeof r.assetId !== 'string' || !r.assetId.trim()) {
      throw new ApiError(400, `路由 ${r.path} 缺少 assetId`);
    }
    if (typeof r.ttlSeconds !== 'number' || !Number.isFinite(r.ttlSeconds) || r.ttlSeconds <= 0) {
      throw new ApiError(400, `路由 ${r.path} 的 ttlSeconds 必须是正数`);
    }
  }
  if (!Array.isArray(spec.batches) || spec.batches.length === 0) {
    throw new ApiError(400, 'batches 至少包含一个批次');
  }
  const seenProxies = new Set<string>();
  for (const batch of spec.batches) {
    if (!Array.isArray(batch) || batch.length === 0) {
      throw new ApiError(400, '每个批次必须是非空代理 id 数组');
    }
    for (const pid of batch) {
      if (typeof pid !== 'string' || !pid.trim()) throw new ApiError(400, '批次中的代理 id 非法');
      if (seenProxies.has(pid)) throw new ApiError(400, `代理 ${pid} 不能出现在多个批次`);
      seenProxies.add(pid);
    }
  }
  if (spec.preheat !== undefined && typeof spec.preheat !== 'boolean') {
    throw new ApiError(400, 'preheat 必须是布尔值（可选，缺省为 false）');
  }
}

/**
 * 发布状态机。所有推进都以代理心跳上报的“实际生效配置”为准（真相源），
 * 命令本身幂等且可由持久化状态重新推导，因此发布器重启后可直接接手。
 */
export class ReleaseEngine {
  private readonly state: {
    nextReleaseSeq: number;
    nextEpoch: number;
    releases: ReleaseRecord[];
    invalidations: InvalidationRecord[];
  };
  private readonly persistFn: () => void;
  private readonly clockFn: () => number;
  /** 由 server 注入的代理登记表查询（发布器重启后随心跳重建）。 */
  private registryLookup: ((proxyId: string) => ProxyRegistryEntry | undefined) | null = null;

  constructor(
    state: {
      nextReleaseSeq: number;
      nextEpoch: number;
      releases: ReleaseRecord[];
      invalidations: InvalidationRecord[];
    },
    persist: () => void,
    clock: () => number = () => Date.now(),
  ) {
    this.state = state;
    this.persistFn = persist;
    this.clockFn = clock;
  }

  /** 注入代理登记表查询函数，使预热闸门能以最近心跳的缓存实况复核。 */
  setRegistryLookup(fn: (proxyId: string) => ProxyRegistryEntry | undefined): void {
    this.registryLookup = fn;
  }

  private persist(): void {
    this.persistFn();
  }

  private clock(): number {
    return this.clockFn();
  }

  list(): ReleaseRecord[] {
    return this.state.releases;
  }

  get(id: string): ReleaseRecord {
    const rec = this.state.releases.find((r) => r.id === id);
    if (!rec) throw new ApiError(404, `发布单不存在: ${id}`);
    return rec;
  }

  createRelease(spec: ReleaseSpec): ReleaseRecord {
    validateSpec(spec);
    const active = this.state.releases.find((r) => ACTIVE_STATUSES.has(r.status));
    if (active) {
      throw new ApiError(409, `已有未结束的发布 ${active.id}（状态 ${active.status}），请先等待完成、暂停或回退`);
    }
    const seq = ++this.state.nextReleaseSeq;
    const id = `rel-${seq}`;
    const now = this.clock();
    const configVersion = applyConfigVersion(id, spec.targetVersion, spec.routes);
    const proxies: Record<string, ProxyReleaseState> = {};
    for (const batch of spec.batches) {
      for (const pid of batch) {
        proxies[pid] = {
          proxyId: pid,
          phase: 'waiting',
          baseline: null,
          applyConfigVersion: configVersion,
          appliedConfigVersion: null,
          rollbackConfigVersion: null,
          rollbackAppliedVersion: null,
          preheatState: null,
        };
      }
    }
    const rec: ReleaseRecord = {
      ...spec,
      id,
      seq,
      createdAt: now,
      updatedAt: now,
      status: 'running',
      pauseRequested: false,
      currentBatch: 0,
      proxies,
      events: [
        {
          at: now,
          type: 'created',
          detail:
            `targetVersion=${spec.targetVersion}, batches=${spec.batches.length}` +
            (spec.preheat ? ', preheat=on（批次预热闸门启用）' : ''),
        },
      ],
    };
    this.state.releases.push(rec);
    this.touch(rec);
    this.persist();
    return rec;
  }

  pause(id: string): ReleaseRecord {
    const rec = this.get(id);
    if (rec.status === 'paused') return rec;
    if (rec.status !== 'running') {
      throw new ApiError(409, `发布 ${id} 当前状态为 ${rec.status}，只有运行中（含暂停收尾）的发布可以暂停`);
    }
    rec.pauseRequested = true;
    this.addEvent(rec, 'pause-requested', '当前开放批允许已发出的切换收尾，之后暂停');
    this.touch(rec);
    this.persist();
    return rec;
  }

  resume(id: string): ReleaseRecord {
    const rec = this.get(id);
    if (rec.status !== 'paused') {
      throw new ApiError(409, `发布 ${id} 当前状态为 ${rec.status}，只有已暂停的发布可以继续`);
    }
    rec.status = 'running';
    rec.pauseRequested = false;
    this.addEvent(rec, 'resumed', `从批次 ${rec.currentBatch} 继续放行`);
    this.touch(rec);
    this.persist();
    return rec;
  }

  rollback(id: string): ReleaseRecord {
    const rec = this.get(id);
    if (rec.status === 'rolling_back') return rec;
    if (rec.status === 'rolled_back') throw new ApiError(409, `发布 ${id} 已经回退完成`);
    if (rec.status === 'completed') {
      const latest = this.state.releases[this.state.releases.length - 1];
      if (!latest || latest.id !== rec.id) {
        throw new ApiError(409, '只能回退最近一次发布');
      }
    } else if (rec.status !== 'running' && rec.status !== 'paused') {
      throw new ApiError(409, `发布 ${id} 当前状态为 ${rec.status}，不能回退`);
    }
    rec.status = 'rolling_back';
    rec.pauseRequested = false;
    this.addEvent(rec, 'rollback-requested', '将把所有已被本发布触及的代理恢复到各自基线配置');
    this.touch(rec);
    this.persist();
    return rec;
  }

  /** 确认某素材的缓存失效边界（即使代理全部停机也能完成并持久化）。 */
  confirmInvalidation(assetId: string, reason?: string): InvalidationRecord {
    if (typeof assetId !== 'string' || !assetId.trim()) {
      throw new ApiError(400, 'assetId 不能为空');
    }
    const epoch = ++this.state.nextEpoch;
    const seq = this.state.invalidations.filter((r) => r.assetId === assetId).length + 1;
    const record: InvalidationRecord = {
      assetId,
      epoch,
      seq,
      confirmedAt: this.clock(),
      reason,
    };
    this.state.invalidations.push(record);
    this.persist();
    return record;
  }

  /**
   * 处理一次代理心跳，返回该代理此刻应执行的命令。
   * 状态推进、批次闸门、暂停/回退全部在这一个入口内完成。
   */
  handleHeartbeat(hb: HeartbeatRequest): ControlCommand {
    let command: ControlCommand = { kind: 'none' };
    let mutated = false;

    for (const rec of this.state.releases) {
      if (rec.status === 'completed' || rec.status === 'rolled_back') continue;
      const ps = rec.proxies[hb.proxyId];
      if (!ps) continue;

      if (this.reconcileReport(rec, ps, hb)) mutated = true;
      if (rec.preheat && this.reconcilePreheat(rec, ps, hb)) mutated = true;
      const cmd = this.commandForProxy(rec, ps, hb);
      if (cmd.kind !== 'none') command = cmd;
      if (this.advance(rec)) mutated = true;
    }

    if (mutated) this.persist();
    return command;
  }

  /**
   * 构造心跳响应里的预热清单（只读）：仅对“预热发布、running、当前开放批次、尚未切换”的代理给出。
   * 同时附带发布器侧每个素材的最新失效水位，代理据此判定是否还有未落实的失效边界。
   */
  preheatManifestFor(hb: HeartbeatRequest): NonNullable<HeartbeatResponse['preheat']> | undefined {
    for (const rec of this.state.releases) {
      if (rec.status !== 'running' || !rec.preheat) continue;
      const ps = rec.proxies[hb.proxyId];
      if (!ps || ps.phase !== 'waiting') continue;
      const cursor = rec.currentBatch;
      if (cursor >= rec.batches.length) continue;
      if (!rec.batches[cursor]!.includes(hb.proxyId)) continue;
      const items = preheatItems(rec.routes);
      const watermarks: Record<string, number> = {};
      for (const item of items) watermarks[item.assetId] = this.latestInvalidationEpoch(item.assetId);
      return { configVersion: ps.applyConfigVersion!, batchIndex: cursor, items, watermarks };
    }
    return undefined;
  }

  /**
   * 用心跳里的预热上报校正持久化的预热状态。
   * 就绪与否以代理自报为准——代理按自己“当前”缓存逐条核对 TTL，
   * 能捕捉心跳快照组装之后、下一轮对账之前被失效边界清掉的条目；
   * 闸门（preheatGateOpen）还会再用发布器侧的缓存/水位口径独立复核一次。
   */
  private reconcilePreheat(rec: ReleaseRecord, ps: ProxyReleaseState, hb: HeartbeatRequest): boolean {
    if (rec.status === 'rolling_back') return false;
    if (ps.phase !== 'waiting') return false;
    const cursor = rec.currentBatch;
    if (cursor >= rec.batches.length) return false;
    if (!rec.batches[cursor]!.includes(hb.proxyId)) return false;
    if (!hb.preheat || hb.preheat.configVersion !== ps.applyConfigVersion) return false;

    const ready = hb.preheat.ready === true;
    const now = this.clock();
    const wasReady = ps.preheatState?.ready === true;
    const prevUpdated = ps.preheatState?.updatedAt ?? 0;
    ps.preheatState = {
      configVersion: hb.preheat.configVersion,
      ready,
      updatedAt: now,
      commandedAt: ps.preheatState?.commandedAt ?? now,
      readyAt: ready ? (ps.preheatState?.readyAt ?? now) : undefined,
      lastReport: hb.preheat,
    };
    if (ready && !wasReady) {
      this.addEvent(rec, 'preheat-ready', `${ps.proxyId} 已按目标 TTL 备齐全部 ${hb.preheat.items.length} 个素材`);
      return true;
    }
    return now !== prevUpdated; // 每次心跳都推进 updatedAt（离线闸门依据），并落盘
  }

  /**
   * 预热就绪判定：每个目标素材都有未过 TTL 的缓存条目，
   * 且代理已追平发布器侧该素材当前的全局失效水位（旧副本不可能越过失效边界）。
   */
  private preheatReady(items: PreheatItem[], cache: ProxyCacheReport | null | undefined): boolean {
    if (!cache) return false;
    const now = this.clock();
    const entryByAsset = new Map(cache.entries.map((e) => [e.assetId, e]));
    for (const item of items) {
      const entry = entryByAsset.get(item.assetId);
      if (!entry) return false;
      if (now - entry.fetchedAt > item.ttlSeconds * 1000) return false;
      const watermark = this.latestInvalidationEpoch(item.assetId);
      if ((cache.invalidations[item.assetId] ?? 0) < watermark) return false;
    }
    return true;
  }

  /**
   * 批次预热闸门：批内每台代理都在最近一次新鲜心跳中上报了
   * “目标配置版本一致 + 全部素材按 TTL 备齐 + 已追平全局失效水位”，才放行。
   * 离线代理（无心跳/上报过期）使闸门保持关闭。
   */
  private preheatGateOpen(rec: ReleaseRecord, batch: string[]): boolean {
    const now = this.clock();
    const items = preheatItems(rec.routes);
    return batch.every((id) => {
      const ps = rec.proxies[id]!;
      const st = ps.preheatState;
      if (!st || st.configVersion !== ps.applyConfigVersion) return false;
      if (now - st.updatedAt > PREHEAT_FRESH_MS) return false;
      if (!st.ready || !st.lastReport || !st.lastReport.ready) return false;
      if (st.lastReport.watermarksAhead !== true) return false;
      // 以发布器侧的全局失效水位 + 最近心跳的缓存实况独立复核，
      // 确保“失效已确认但代理尚未追平”的心跳窗口里闸门绝不放行。
      return this.preheatReady(items, this.registryLookup?.(id)?.cache);
    });
  }

  private latestInvalidationEpoch(assetId: string): number {
    let epoch = 0;
    for (const inv of this.state.invalidations) {
      if (inv.assetId === assetId && inv.epoch > epoch) epoch = inv.epoch;
    }
    return epoch;
  }

  /** 用代理上报的实际生效版本校正状态（发布器重启后这是接手的关键）。 */
  private reconcileReport(rec: ReleaseRecord, ps: ProxyReleaseState, hb: HeartbeatRequest): boolean {
    const reported = hb.applied?.configVersion ?? 'empty';
    let changed = false;

    if (rec.status === 'rolling_back') {
      // 回退期间，代理可能刚好完成了本发布的切换（在途 apply 收尾），先承认它。
      if (
        ps.phase !== 'applied' &&
        ps.phase !== 'rolled-back' &&
        ps.applyConfigVersion &&
        reported === ps.applyConfigVersion
      ) {
        ps.phase = 'applied';
        ps.appliedConfigVersion = reported;
        ps.appliedAt = this.clock();
        this.addEvent(rec, 'proxy-applied', `${ps.proxyId} 实际启用 ${rec.targetVersion}（回退前收尾）`);
        changed = true;
      }
      if (
        ps.phase === 'rollback-commanded' &&
        ps.rollbackConfigVersion &&
        reported === ps.rollbackConfigVersion
      ) {
        ps.phase = 'rolled-back';
        ps.rollbackAppliedVersion = reported;
        ps.rolledBackAt = this.clock();
        this.addEvent(rec, 'proxy-rolled-back', `${ps.proxyId} 已恢复发布前配置`);
        changed = true;
      }
      return changed;
    }

    if (ps.phase !== 'applied' && ps.applyConfigVersion && reported === ps.applyConfigVersion) {
      ps.phase = 'applied';
      ps.appliedConfigVersion = reported;
      ps.appliedAt = this.clock();
      this.addEvent(rec, 'proxy-applied', `${ps.proxyId} 实际启用目标版本 ${rec.targetVersion}`);
      return true;
    }
    return changed;
  }

  private commandForProxy(
    rec: ReleaseRecord,
    ps: ProxyReleaseState,
    hb: HeartbeatRequest,
  ): ControlCommand {
    if (rec.status === 'rolling_back') {
      return this.rollbackCommand(rec, ps, hb);
    }

    // running 或 paused 的发布。
    if (rec.status === 'paused') return { kind: 'none' }; // 暂停边界：持有批次不再下发
    const cursor = rec.currentBatch;
    if (cursor >= rec.batches.length) return { kind: 'none' };
    const batch = rec.batches[cursor]!;
    if (!batch.includes(hb.proxyId)) return { kind: 'none' }; // 批次闸门：未轮到的代理拿不到目标配置

    if (ps.phase === 'applied') return { kind: 'none' };

    // 预热发布：当前批全部代理都按目标 TTL 备齐素材之前，任何一台都拿不到切换命令。
    // 代理在 waiting 阶段只收到 preheat 命令（不改变其生效配置）。
    if (rec.preheat && ps.phase === 'waiting') {
      const gateOpen = this.preheatGateOpen(rec, batch);
      if (!gateOpen) {
        const items = preheatItems(rec.routes);
        if (!ps.preheatState?.commandedAt) {
          ps.preheatState = {
            ...(ps.preheatState ?? { configVersion: ps.applyConfigVersion!, ready: false, lastReport: null }),
            commandedAt: this.clock(),
            updatedAt: ps.preheatState?.updatedAt ?? this.clock(),
          };
          this.addEvent(rec, 'preheat-commanded', `${ps.proxyId} 开始批次 ${cursor} 预热（${items.length} 个素材）`);
          this.persist();
        }
        return { kind: 'preheat', configVersion: ps.applyConfigVersion!, batchIndex: cursor, items };
      }
      // 闸门放行只在“本批第一个拿到切换命令的代理”处记录一次事件。
      if (batch.every((id) => rec.proxies[id]!.phase === 'waiting')) {
        this.addEvent(rec, 'preheat-gate-open', `批次 ${cursor} 全部代理预热就绪，允许切换`);
      }
    }

    if (ps.phase === 'waiting') {
      // 首次向该代理下发：把它当前实际上报的配置原样存为基线（各自发布前的配置）。
      const baseline: AppliedConfig = hb.applied
        ? {
            configVersion: hb.applied.configVersion,
            routes: hb.applied.routes.map((r) => ({ ...r })),
            releaseId: hb.applied.releaseId,
            targetVersion: hb.applied.targetVersion,
          }
        : { configVersion: 'empty', routes: [] };
      ps.baseline = baseline;
      ps.phase = 'commanded';
      ps.commandedAt = this.clock();
      this.addEvent(rec, 'switch-commanded', `${ps.proxyId} 收到 ${rec.targetVersion} 切换命令（批次 ${cursor}）`);
      this.persist(); // 基线与命令状态立即落盘，发布器随时重启都可重建同一命令
    }

    const config: AppliedConfig = {
      configVersion: ps.applyConfigVersion!,
      routes: rec.routes.map((r) => ({ ...r })),
      releaseId: rec.id,
      targetVersion: rec.targetVersion,
    };
    return { kind: 'apply', config, batchIndex: cursor };
  }

  private rollbackCommand(rec: ReleaseRecord, ps: ProxyReleaseState, _hb: HeartbeatRequest): ControlCommand {
    // 从未被本发布触及的代理（还在后续批次）无需回退。
    if (ps.phase === 'waiting' || ps.phase === 'rolled-back') return { kind: 'none' };
    // apply 尚在途中（代理还没上报生效）时，等下一次心跳先 reconcile。
    if (ps.phase !== 'applied' && ps.phase !== 'rollback-commanded') return { kind: 'none' };

    if (!ps.baseline) {
      ps.baseline = { configVersion: 'empty', routes: [] };
      this.addEvent(rec, 'baseline-missing', `${ps.proxyId} 缺少基线，回退为空配置`);
    }
    if (!ps.rollbackConfigVersion) {
      ps.rollbackConfigVersion = ps.baseline.configVersion;
      ps.phase = 'rollback-commanded';
      ps.rollbackCommandedAt = this.clock();
      this.addEvent(rec, 'rollback-commanded', `${ps.proxyId} 恢复基线 ${ps.baseline.configVersion}`);
      this.persist();
    }
    return { kind: 'rollback', config: ps.baseline };
  }

  /** 批次推进与终态判定。返回是否发生了状态变更。 */
  private advance(rec: ReleaseRecord): boolean {
    let changed = false;

    if (rec.status === 'rolling_back') {
      const touched = Object.values(rec.proxies).filter((p) => p.phase !== 'waiting');
      if (touched.length === 0) {
        // 预热发布可能在任何一台切换之前就被回退：没有代理被触及，直接终态。
        rec.status = 'rolled_back';
        rec.pauseRequested = false;
        this.addEvent(rec, 'rolled-back', '回退时尚无代理被本发布触及（预热未放行），无配置需要恢复');
        return true;
      }
      if (touched.every((p) => p.phase === 'rolled-back')) {
        rec.status = 'rolled_back';
        rec.pauseRequested = false;
        this.addEvent(rec, 'rolled-back', `${touched.length} 个代理全部恢复发布前配置`);
        changed = true;
      }
      return changed;
    }

    if (rec.status !== 'running' && rec.status !== 'paused') return false;

    let advanced = false;
    while (rec.currentBatch < rec.batches.length) {
      const ids = rec.batches[rec.currentBatch]!;
      const allApplied = ids.every((id) => rec.proxies[id]?.phase === 'applied');
      if (!allApplied) break;
      rec.currentBatch += 1;
      advanced = true;
      changed = true;
      this.addEvent(rec, 'batch-completed', `批次 ${rec.currentBatch - 1}（${ids.join(', ')}）全部实际启用目标版本`);
    }

    if (rec.currentBatch >= rec.batches.length) {
      if (rec.status === 'running') {
        rec.status = 'completed';
        rec.pauseRequested = false;
        this.addEvent(rec, 'completed', `全部 ${rec.batches.length} 个批次已生效`);
        changed = true;
      }
      return changed;
    }

    // 预热发布且当前批尚未放行任何切换（全部仍在 waiting）时收到暂停请求：
    // 先于批次推进判断——即使本次心跳刚好完成预热，暂停请求也优先，闸门不打开、
    // commandForProxy 下一次即返回 none，尚未放行的新版绝不会生效。
    if (rec.preheat && rec.pauseRequested && rec.status === 'running') {
      const ids = rec.batches[rec.currentBatch]!;
      const gateUnopened = ids.every((id) => rec.proxies[id]?.phase === 'waiting');
      if (gateUnopened) {
        rec.status = 'paused';
        rec.pauseRequested = false;
        this.addEvent(rec, 'paused', `批次 ${rec.currentBatch} 预热期间暂停：切换命令未放行，任何代理都不会启用新版`);
        return true;
      }
    }

    // 非预热（或闸门已放行）场景：当前批继续收尾；只有游标刚移到下一批边界时才进入 paused。
    if (rec.pauseRequested && advanced && rec.status === 'running') {
      rec.status = 'paused';
      rec.pauseRequested = false;
      this.addEvent(rec, 'paused', `已在批次 ${rec.currentBatch} 边界暂停，下一批未放行`);
      changed = true;
    }

    return changed;
  }

  private addEvent(rec: ReleaseRecord, type: string, detail?: string): void {
    rec.events.push({ at: this.clock(), type, detail });
    if (rec.events.length > 400) rec.events.splice(0, rec.events.length - 400);
    rec.updatedAt = this.clock();
  }

  private touch(rec: ReleaseRecord): void {
    rec.updatedAt = this.clock();
  }
}
