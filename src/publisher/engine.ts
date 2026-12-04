import {
  INVALIDATION_BATCH_LIMIT,
  type AppliedConfig,
  type ControlCommand,
  type HeartbeatRequest,
  type InvalidationBatch,
  type InvalidationRecord,
  type ProxyReleaseState,
  type ReleaseRecord,
  type ReleaseSpec,
  type RouteSpec,
} from '../shared/types.ts';
import { applyConfigVersion } from '../shared/util.ts';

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
    invalidationAcks: Record<string, number>;
  };
  private readonly persistFn: () => void;
  private readonly clockFn: () => number;

  constructor(
    state: {
      nextReleaseSeq: number;
      nextEpoch: number;
      releases: ReleaseRecord[];
      invalidations: InvalidationRecord[];
      invalidationAcks: Record<string, number>;
    },
    persist: () => void,
    clock: () => number = () => Date.now(),
  ) {
    this.state = state;
    this.persistFn = persist;
    this.clockFn = clock;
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
      events: [{ at: now, type: 'created', detail: `targetVersion=${spec.targetVersion}, batches=${spec.batches.length}` }],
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
   * 记录某代理已持久化落实的失效游标。游标只进不退：
   * 权威进度以代理心跳上报为准（它落实后才会上报），这里同时落盘，
   * 发布器重启后仍可观测每个代理的补账进度，并作为续补参照。
   */
  acknowledgeInvalidations(proxyId: string, ack: number): boolean {
    if (!Number.isFinite(ack) || ack <= 0) return false;
    const prev = this.state.invalidationAcks[proxyId] ?? 0;
    if (ack <= prev) return false;
    this.state.invalidationAcks[proxyId] = ack;
    this.persist();
    return true;
  }

  /**
   * 计算一次心跳轮次要下发给代理的失效批次（补账）。
   *
   * 以“本轮开始时”的完整失效历史与代理已确认游标为准：
   * 1. 只考虑 epoch 严格大于 ack 的记录（游标之后的新/漏失效）；
   * 2. 每个素材只保留该素材在本轮快照中的最后一次失效——代理只需把水位
   *    推进到该 epoch 并清一次缓存；同一素材本轮之前的其余失效留待后续轮次；
   * 3. 按 epoch 升序截断到 INVALIDATION_BATCH_LIMIT 条；
   * 4. 只要还有任何 epoch 大于 ack 的记录未放进本批，hasMore=true。
   *
   * 追平且没有新失效时返回空批次，心跳双向传输的失效数据量恒为 0，
   * 与完整失效历史长度无关。
   */
  buildInvalidationBatch(ack: number): InvalidationBatch {
    const pending = this.state.invalidations.filter((r) => r.epoch > ack);
    if (pending.length === 0) return { records: [], hasMore: false };

    // 每素材取截至本轮开始时的最后一次失效（历史按 epoch 升序追加，后者覆盖前者）。
    const latestByAsset = new Map<string, InvalidationRecord>();
    for (const rec of pending) latestByAsset.set(rec.assetId, rec);
    const deduped = [...latestByAsset.values()].sort((a, b) => a.epoch - b.epoch);

    const limited = deduped.slice(0, INVALIDATION_BATCH_LIMIT);
    const lastDeliveredEpoch = limited[limited.length - 1]!.epoch;
    // 还有未下发记录：要么去重后仍超过单轮上限，要么被去重掉的更早失效尚未经轮次确认。
    const hasMore =
      deduped.length > limited.length || pending.some((r) => r.epoch > lastDeliveredEpoch);
    return { records: limited, hasMore };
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
      const cmd = this.commandForProxy(rec, ps, hb);
      if (cmd.kind !== 'none') command = cmd;
      if (this.advance(rec)) mutated = true;
    }

    if (mutated) this.persist();
    return command;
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
      if (touched.length > 0 && touched.every((p) => p.phase === 'rolled-back')) {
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

    // 暂停请求挂起时：当前批（游标所指、尚未全部生效）继续收尾；
    // 只有当某一批刚刚全部完成、游标移到下一批边界时，才真正进入 paused。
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
