import type {
  AppliedConfig,
  ControlCommand,
  HeartbeatRequest,
  InvalidationRecord,
  ProxyReleaseState,
  ReleaseRecord,
  ReleaseSpec,
  RouteSpec,
} from '../shared/types.ts';
import { applyConfigVersion } from '../shared/util.ts';
import type { LeaseDecision, LeaseManager } from './leases.ts';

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
  };
  private readonly persistFn: () => void;
  private readonly clockFn: () => number;
  /** active 租约（判定代理前后任与当前批闸门的“实际生效”归属）。 */
  private readonly leases: LeaseManager;

  constructor(
    state: {
      nextReleaseSeq: number;
      nextEpoch: number;
      releases: ReleaseRecord[];
      invalidations: InvalidationRecord[];
    },
    persist: () => void,
    leases: LeaseManager,
    clock: () => number = () => Date.now(),
  ) {
    this.state = state;
    this.persistFn = persist;
    this.leases = leases;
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
   * 处理一次代理心跳，返回该代理此刻应执行的命令。
   * 状态推进、批次闸门、暂停/回退全部在这一个入口内完成。
   *
   * 只有被授予 active 角色的实例心跳才会推进状态/拿命令：
   * 同一 proxyId 的旧实例（迟到心跳）即使上报了新版本号也不能被认可。
   */
  handleHeartbeat(hb: HeartbeatRequest, lease: LeaseDecision): ControlCommand {
    let command: ControlCommand = { kind: 'none' };
    let mutated = false;

    for (const rec of this.state.releases) {
      if (rec.status === 'completed' || rec.status === 'rolled_back') continue;
      const ps = rec.proxies[hb.proxyId];
      if (!ps) continue;

      if (lease.isActive) {
        if (this.reconcileReport(rec, ps, hb, lease)) mutated = true;
        const cmd = this.commandForProxy(rec, ps, hb, lease);
        if (cmd.kind !== 'none') command = cmd;
      }
      // 批次推进始终按持久化状态重算：即使本次心跳被冻结，也能识别已由 active 实例满足的闸门。
      if (this.advance(rec)) mutated = true;
    }

    if (mutated) this.persist();
    return command;
  }

  /**
   * active 实例换任/接班：同一 proxyId 的报告证据必须来自当前实例。
   * 已 applied 的代理若被继任实例顶替，回到 commanded，等待继任者实际生效后才放行。
   */
  private noteLeaseChange(rec: ReleaseRecord, ps: ProxyReleaseState, lease: LeaseDecision): boolean {
    if (!lease.changed) return false;
    // 换代必须被记录（哪怕当前阶段不是 applied）：它说明同一 proxyId 换了实例，
    // 该代理此前（以及后续）的实际生效证据都必须按新代数重新确认。
    if (ps.phase === 'waiting' || ps.phase === 'commanded') {
      ps.appliedLease = lease.generation;
      rec.updatedAt = this.clock();
      this.addEvent(
        rec,
        'proxy-instance-changed',
        `${ps.proxyId} active 实例换代（代数 ${lease.generation}）：需由新实例重新上报实际生效`,
      );
      return true;
    }
    if (ps.phase !== 'applied' && ps.phase !== 'rolled-back') return false;
    ps.phase = 'commanded';
    ps.appliedConfigVersion = null;
    ps.appliedAt = undefined;
    ps.appliedLease = lease.generation;
    this.addEvent(
      rec,
      'proxy-instance-changed',
      `${ps.proxyId} active 实例换代（代数 ${lease.generation}）：${ps.proxyId} 需重新上报实际生效后才放行`,
    );
    return true;
  }

  /** 用代理上报的实际生效版本校正状态（发布器重启后这是接手的关键）。 */
  private reconcileReport(
    rec: ReleaseRecord,
    ps: ProxyReleaseState,
    hb: HeartbeatRequest,
    lease: LeaseDecision,
  ): boolean {
    const reported = hb.applied?.configVersion ?? 'empty';
    let changed = this.noteLeaseChange(rec, ps, lease);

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
        ps.appliedLease = lease.generation;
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
      ps.appliedLease = lease.generation;
      this.addEvent(rec, 'proxy-applied', `${ps.proxyId} 实际启用目标版本 ${rec.targetVersion}`);
      return true;
    }
    return changed;
  }

  private commandForProxy(
    rec: ReleaseRecord,
    ps: ProxyReleaseState,
    hb: HeartbeatRequest,
    lease: LeaseDecision,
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

    if (ps.phase === 'applied' && ps.appliedLease === lease.generation) return { kind: 'none' };

    if (ps.phase === 'waiting' || ps.phase === 'applied') {
      // 首次向该代理下发：把它当前实际上报的配置原样存为基线（各自发布前的配置）。
      // 若是继任实例接替已 applied 的代理，则沿用其基线；除非基线不存在才重新捕获。
      if (!ps.baseline || ps.phase === 'waiting') {
        const baseline: AppliedConfig = hb.applied
          ? {
              configVersion: hb.applied.configVersion,
              routes: hb.applied.routes.map((r) => ({ ...r })),
              releaseId: hb.applied.releaseId,
              targetVersion: hb.applied.targetVersion,
            }
          : { configVersion: 'empty', routes: [] };
        ps.baseline = baseline;
      }
      ps.phase = 'commanded';
      ps.appliedConfigVersion = null;
      ps.appliedLease = lease.generation;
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
      // 闸门以“当前 active 实例的实际生效”为准：
      // 若本批某代理被继任实例顶替（applied 记录属于旧代数），必须在推进前回到 commanded，
      // 让发布器把目标命令重新发给在任实例，等到它上报实际生效后才放行。
      let reopened = false;
      for (const id of ids) {
        const ps = rec.proxies[id];
        if (!ps || ps.phase !== 'applied') continue;
        const lease = this.leases.get(id);
        if (lease && typeof ps.appliedLease === 'number' && ps.appliedLease !== lease.generation) {
          ps.phase = 'commanded';
          ps.appliedConfigVersion = null;
          ps.appliedAt = undefined;
          ps.appliedLease = lease.generation;
          reopened = true;
          this.addEvent(
            rec,
            'proxy-instance-changed',
            `${id} 的 active 实例已换代（代数 ${lease.generation}），本批重新等待其实际生效`,
          );
        }
      }
      if (reopened) {
        changed = true;
        break;
      }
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
