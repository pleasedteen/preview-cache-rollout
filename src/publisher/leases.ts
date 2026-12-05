import type { AppliedConfig, HeartbeatRequest, ProxyLeaseRecord, PublisherState } from '../shared/types.ts';

const DEFAULT_POLL_MS = 200;
const MIN_LEASE_MS = 500;
/** 租约 = max(下限, 心跳周期 × 3 + 启用延迟 + 余量)；要连续多次丢心跳才可能换任。 */
const LEASE_MARGIN_MS = 250;

export interface LeaseDecision {
  /** 本次心跳是否为当前 active 实例（只有 active 的心跳会被采纳为“实际生效”证据）。 */
  isActive: boolean;
  /** 是否发生了换任（旧实例被继任者顶替，或首次出现）。 */
  changed: boolean;
  /** 该实例此刻持有的租约代数。 */
  generation: number;
  /** 当前 active 实例的 instanceId。 */
  activeInstanceId: string | null;
  /** 本次心跳是否被采纳（fenced 的迟到心跳不采纳任何状态）。 */
  accepted: boolean;
  /** 换任前上一任被采纳的配置（用于基线捕获与继任者首个请求前恢复）。 */
  previousConfig: AppliedConfig | null;
}

function leaseDuration(hb: HeartbeatRequest): number {
  const poll = typeof hb.pollMs === 'number' && hb.pollMs > 0 ? hb.pollMs : DEFAULT_POLL_MS;
  const apply = typeof hb.applyDelayMs === 'number' && hb.applyDelayMs > 0 ? hb.applyDelayMs : 0;
  return Math.max(MIN_LEASE_MS, poll * 3 + apply + LEASE_MARGIN_MS);
}

function snapshotConfig(config: AppliedConfig | null | undefined): AppliedConfig | null {
  if (!config) return null;
  const routes = Array.isArray(config.routes) ? config.routes : [];
  return {
    configVersion: config.configVersion,
    routes: routes.map((r) => ({ ...r })),
    releaseId: config.releaseId,
    targetVersion: config.targetVersion,
  };
}

function sameConfig(a: AppliedConfig | null, b: AppliedConfig | null): boolean {
  return Boolean(a && b && a.configVersion === b.configVersion
    && JSON.stringify(a.routes) === JSON.stringify(b.routes));
}

/**
 * 代理 active 租约判定（同一 proxyId 同一时刻只允许一份接素材请求）：
 * - 用 instanceId 区分同一 proxyId 的前后任进程；
 * - “在任者优先”：发布器会探测在任实例存活，健康则新实例只能 standby；
 *   在任实例退出（探测不可达）或租约过期时，继任实例立即接班；
 * - 换任后旧实例迟到的心跳一律 fenced：既不续租，也不能覆盖新实例的实际版本；
 * - 租约是时间窗口，发布器停机不会打断在任代理（在任代理继续用本地配置服务）；
 * - 租约跨发布器重启持久化（含最后一个被采纳的配置），所以重启后仍能区分前后任，
 *   并让继任实例（哪怕空缓存）在首个请求前恢复最后采纳的路由与 TTL。
 */
export class LeaseManager {
  private readonly leases: Record<string, ProxyLeaseRecord>;
  private readonly persistFn: () => void;
  private readonly clockFn: () => number;

  constructor(
    state: Pick<PublisherState, 'proxyLeases'>,
    persist: () => void,
    clock: () => number = () => Date.now(),
  ) {
    this.leases = state.proxyLeases;
    this.persistFn = persist;
    this.clockFn = clock;
    // 发布器重启后，上一进程认可过的“实际生效”证据不再可信：
    // 推进租约代数，当前批必须等到在任实例重新上报实际生效才放行。
    // （已在发布前 applied 的代理会在下一次心跳被要求重新确认；命令本身幂等。）
    let bumped = false;
    for (const rec of Object.values(this.leases)) {
      if (rec && typeof rec === 'object') {
        rec.generation = (rec.generation ?? 0) + 1;
        bumped = true;
      }
    }
    if (bumped) this.persistFn();
  }

  get(proxyId: string): ProxyLeaseRecord | undefined {
    return this.leases[proxyId];
  }

  list(): ProxyLeaseRecord[] {
    return Object.values(this.leases);
  }

  /** 当前 active 实例最后一次被采纳的配置（继任实例恢复用）。 */
  acceptedConfig(proxyId: string): AppliedConfig | null {
    return this.leases[proxyId]?.config ?? null;
  }

  /**
   * 判定并续租；角色/代数/采纳配置变化时同步落盘。
   * activeAlive：发布器对“在任实例”做的存活探测结果（undefined 表示未探测/未知）。
   * 在任者优先：探测确认在任实例仍健康时，启动更晚的新实例也只能 standby；
   * 探测确认在任实例不可达、或新实例启动时间更晚且没有在任实例可探测时，才换任。
   */
  decide(hb: HeartbeatRequest, activeAlive?: boolean): LeaseDecision {
    const now = this.clockFn();
    const incoming = hb.instanceId ?? null;
    const existing = this.leases[hb.proxyId];
    const previousConfig = existing?.config ?? null;
    const duration = leaseDuration(hb);

    // 无 instanceId 的旧代理（兼容旧协议）：退化为“存活即 active”，仍按租约过期换任。
    if (!incoming) {
      if (!existing) {
        const rec: ProxyLeaseRecord = {
          proxyId: hb.proxyId,
          activeInstanceId: null,
          generation: 1,
          leaseExpiresAt: now + duration,
          lastActiveSeen: now,
          activeSince: now,
        };
        this.leases[hb.proxyId] = rec;
        this.persistFn();
        return {
          isActive: true, changed: true, generation: 1, activeInstanceId: null,
          accepted: true, previousConfig: null,
        };
      }
      // 兼容旧协议：若已有明确的 active 实例，只有同一 pid 的旧式心跳才续租，
      // 其他进程（哪怕没带 instanceId）一律 fenced，防止旧代理迟到心跳覆盖新实例。
      if (existing.activeInstanceId && existing.activePid !== undefined && hb.pid !== existing.activePid) {
        return {
          isActive: false, changed: false, generation: existing.generation,
          activeInstanceId: existing.activeInstanceId, accepted: false, previousConfig,
        };
      }
      existing.leaseExpiresAt = now + duration;
      existing.lastActiveSeen = now;
      return {
        isActive: true, changed: false, generation: existing.generation,
        activeInstanceId: existing.activeInstanceId, accepted: true, previousConfig,
      };
    }

    if (existing && existing.activeInstanceId === incoming) {
      existing.leaseExpiresAt = now + duration;
      existing.lastActiveSeen = now;
      if (hb.pid !== undefined) existing.activePid = hb.pid;
      if (hb.instanceStartedAt !== undefined) existing.activeInstanceStartedAt = hb.instanceStartedAt;
      if (hb.port > 0 && hb.baseUrl && existing.activeBaseUrl !== hb.baseUrl) {
        // 服务地址是“在任实例存活探测”的唯一线索，必须跨发布器重启持久化。
        existing.activeBaseUrl = hb.baseUrl;
        this.persistFn();
      }
      return {
        isActive: true, changed: false, generation: existing.generation,
        activeInstanceId: incoming, accepted: true, previousConfig,
      };
    }

    if (!this.shouldTakeOver(existing, hb, now, activeAlive)) {
      // 旧实例（含发布器重启前的前任）迟到的心跳：冻结，不覆盖新实例。
      return {
        isActive: false, changed: false, generation: existing!.generation,
        activeInstanceId: existing!.activeInstanceId, accepted: false, previousConfig,
      };
    }

    const generation = (existing?.generation ?? 0) + 1;
    const rec: ProxyLeaseRecord = {
      proxyId: hb.proxyId,
      activeInstanceId: incoming,
      activeInstanceStartedAt: hb.instanceStartedAt,
      activePid: hb.pid,
      activeBaseUrl: hb.port > 0 ? hb.baseUrl : existing?.activeBaseUrl,
      generation,
      leaseExpiresAt: now + duration,
      lastActiveSeen: now,
      activeSince: now,
      // 保留上一任被采纳的配置：继任者首个请求前据此恢复路由与 TTL。
      config: existing?.config ?? null,
    };
    this.leases[hb.proxyId] = rec;
    this.persistFn();
    return {
      isActive: true, changed: Boolean(existing), generation,
      activeInstanceId: incoming, accepted: true, previousConfig,
    };
  }

  /**
   * 发布器启动后校验持久化的租约：在任实例地址若已不可达（旧代理进程已退出），
   * 立即把租约标记为失效，这样同 ID 的继任实例第一次心跳就能接班，而不是等待租约过期。
   */
  async refreshLiveness(probe: (url: string, instanceId: string) => Promise<boolean>): Promise<void> {
    let changed = false;
    for (const rec of Object.values(this.leases)) {
      if (!rec.activeInstanceId || !rec.activeBaseUrl) continue;
      const alive = await probe(rec.activeBaseUrl, rec.activeInstanceId);
      if (!alive) {
        rec.generation = (rec.generation ?? 0) + 1;
        rec.leaseExpiresAt = this.clockFn() - 1;
        changed = true;
      }
    }
    if (changed) this.persistFn();
  }

  /**
   * 发布器探测确认某 proxyId 的在任实例已不可达：
   * 推进租约代数并让租约过期——旧实例留下的“实际生效”证据立刻作废，
   * 当前批回到 commanded，等继任实例真正上报生效后才允许放行。
   */
  markDead(proxyId: string): boolean {
    const rec = this.leases[proxyId];
    if (!rec) return false;
    if (!rec.activeInstanceId) return false;
    rec.generation = (rec.generation ?? 0) + 1;
    rec.leaseExpiresAt = this.clockFn() - 1;
    this.persistFn();
    return true;
  }

  /**
   * 采纳 active 实例上报的实际配置：持久化最近一次实际生效配置，
   * 让继任实例（即使空缓存）在第一个请求时就能按它服务，无需等发布器在线。
   */
  accept(hb: HeartbeatRequest): void {
    const rec = this.leases[hb.proxyId];
    if (!rec) return;
    rec.lastActiveSeen = this.clockFn();
    if (hb.port > 0 && hb.baseUrl && rec.activeBaseUrl !== hb.baseUrl) {
      rec.activeBaseUrl = hb.baseUrl;
      this.persistFn();
    }
    const next = snapshotConfig(hb.applied);
    // 新实例启动时的首份上报可能还是初始空配置（本地还没有任何缓存/生效配置）；
    // 绝不能用它覆盖上一任已采纳的配置，否则继任者将失去恢复依据。
    if (next && next.configVersion === 'empty' && rec.config && rec.config.configVersion !== 'empty') {
      rec.leaseExpiresAt = this.clockFn() + leaseDuration(hb);
      this.persistFn();
      return;
    }
    rec.leaseExpiresAt = this.clockFn() + leaseDuration(hb);
    if (!sameConfig(rec.config ?? null, next)) {
      rec.config = next;
      this.persistFn();
    }
  }

  /**
   * 另一个实例是否能接班（按优先级）：
   * 1. 来者启动时间不晚于在任实例 → 只能是前任，直接 fenced；
   * 2. 在任实例探测为健康 → 在任者优先，来者 standby；
   * 3. 在任实例探测不可达 → 继任者立即接班（空缓存也能接力）；
   * 4. 未探测且来者启动更晚 → 接班；无法比较代际时只能等租约过期，绝不抢任；
   * 5. 租约表中没有该 proxyId → 首次出现，直接接管。
   */
  private shouldTakeOver(
    existing: ProxyLeaseRecord | undefined,
    hb: HeartbeatRequest,
    now: number,
    activeAlive?: boolean,
  ): boolean {
    if (!existing) return true;

    // 判定的第一优先级永远是“实例代际”，而不是存活探测：
    // 新实例的进程启动时间更晚，说明它确实是继任者；旧实例的启动时间不更晚，说明它只能是前任。
    const incomingStarted = hb.instanceStartedAt;
    const activeStarted = existing.activeInstanceStartedAt;
    const incomingNewer = incomingStarted !== undefined && activeStarted !== undefined
      && incomingStarted > activeStarted;
    const incomingOlder = incomingStarted !== undefined && activeStarted !== undefined
      && incomingStarted <= activeStarted;

    if (incomingOlder) {
      // 旧实例（含发布器重启前的前任）迟到的心跳：无论探测结果如何都冻结。
      return false;
    }

    // 到这里，来者要么是更新的进程，要么缺少可比较的启动时间（旧协议）。
    // 在任实例仍健康：在任者优先，新实例只能 standby（绝不双活）。
    if (activeAlive === true) return false;
    // 探测确认在任实例不可达：新实例立即接班（空缓存也能接力）。
    if (activeAlive === false) return true;
    // 未探测（看不到在任实例地址等）：新实例确实更晚启动就直接接班；
    // 无法比较代际时只能等租约过期，绝不按“最后一次心跳”抢任。
    if (incomingNewer) return true;
    return existing.leaseExpiresAt <= now;
  }

}
