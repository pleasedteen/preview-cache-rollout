// 共享领域模型与线上协议类型。
// 所有进程（上游 / 发布器 / 代理 / CLI / 测试）只依赖这里的结构。

/** 一条路径路由规则：path 指向某个素材，ttlSeconds 决定该路径读取时的新鲜期。 */
export interface RouteSpec {
  /** 精确路径（如 /banner）或以 /* 结尾的前缀（如 /assets/*）。 */
  path: string;
  assetId: string;
  /** 缓存有效期（秒），按“接入请求时生效的那条规则”计算。 */
  ttlSeconds: number;
}

/** 代理当前实际生效的一份完整配置。configVersion 是幂等键。 */
export interface AppliedConfig {
  /** 配置版本键，例如 rel-3:v2:<routesHash>，或初始的 empty。 */
  configVersion: string;
  routes: RouteSpec[];
  /** 该配置来自哪个发布单 / 哪个维护者版本标签（回退时保留基线原样）。 */
  releaseId?: string;
  targetVersion?: string;
}

/** 维护者提交的发布规格。 */
export interface ReleaseSpec {
  name?: string;
  /** 维护者可读的目标版本号，例如 v2。 */
  targetVersion: string;
  routes: RouteSpec[];
  /**
   * 批次：每一批是一组代理 id；只有当前批所有代理都上报“实际启用目标配置”后，
   * 引擎才会放行下一批。代理 id 可在发布创建后才上线（会一直等待其心跳）。
   */
  batches: string[][];
}

export type ReleaseStatus =
  | 'running' // 正在按批推进（可能已收到暂停请求，正在收尾当前批）
  | 'paused' // 已暂停，下一批未放行
  | 'completed' // 全部批次生效
  | 'rolling_back' // 正在回退
  | 'rolled_back'; // 回退完成

export type ProxyReleasePhase =
  | 'waiting' // 尚未进入任何已开放批次，未收到本发布的切换命令
  | 'commanded' // 切换命令已在心跳响应中给出，等待代理上报生效
  | 'applied' // 代理上报的生效版本与目标配置一致
  | 'rollback-commanded' // 回退命令已给出
  | 'rolled-back'; // 代理已恢复基线配置

/** 发布单中单个代理的状态（持久化，发布器重启后据此接手）。 */
export interface ProxyReleaseState {
  proxyId: string;
  phase: ProxyReleasePhase;
  /** 该代理在被本发布触及之前的实际配置快照——回退的目标。 */
  baseline: AppliedConfig | null;
  /** 本发布给该代理的目标配置版本键。 */
  applyConfigVersion: string | null;
  /** 最近一次与 applyConfigVersion 匹配的上报（实际生效证据）。 */
  appliedConfigVersion: string | null;
  /** 回退命令使用的配置版本（等于 baseline.configVersion）。 */
  rollbackConfigVersion: string | null;
  rollbackAppliedVersion: string | null;
  /**
   * 当前批尚未确认“新代理实际生效”时，闸门要等待的实例代数
   * （同一 proxyId 被继任实例顶替后必须重新收到继任者的实际生效心跳）。
   */
  appliedLease?: number | null;
  commandedAt?: number;
  appliedAt?: number;
  rollbackCommandedAt?: number;
  rolledBackAt?: number;
  lastError?: string;
}

export interface ReleaseEvent {
  at: number;
  type: string;
  detail?: string;
}

export interface ReleaseRecord extends ReleaseSpec {
  id: string;
  seq: number;
  createdAt: number;
  updatedAt: number;
  status: ReleaseStatus;
  /** 暂停请求标志：为 true 时当前开放批允许收尾，但不放下一批。 */
  pauseRequested: boolean;
  /** 批次游标：第一个尚未全部 applied 的批次下标。 */
  currentBatch: number;
  proxies: Record<string, ProxyReleaseState>;
  events: ReleaseEvent[];
}

/** 一次“按素材确认缓存失效”的边界记录。epoch 全局单调递增。 */
export interface InvalidationRecord {
  assetId: string;
  epoch: number;
  /** 该素材自己的失效序号。 */
  seq: number;
  confirmedAt: number;
  reason?: string;
}

export interface ProxyCacheEntryReport {
  assetId: string;
  revision: number;
  fetchedAt: number;
  size: number;
}

export interface ProxyCacheReport {
  entries: ProxyCacheEntryReport[];
  /** 代理已同步到的每个素材的失效 epoch 水位。 */
  invalidations: Record<string, number>;
}

export interface ProxyStats {
  hits: number;
  misses: number;
  stale: number;
  errors: number;
  noRoute: number;
}

/** 代理实例的角色。同一 proxyId 同一时刻只允许一个 active 实例接业务请求。 */
export type ProxyRole = 'active' | 'standby';

/** 代理 -> 发布器 的心跳/上报。 */
export interface HeartbeatRequest {
  proxyId: string;
  /**
   * 代理进程实例的唯一标识（每次进程启动都会生成新值）。
   * 发布器用它区分同一 proxyId 的前任/继任实例：旧实例迟到的心跳不能覆盖新实例。
   */
  instanceId?: string;
  /** 本实例进程启动时间（毫秒时间戳）。 */
  instanceStartedAt?: number;
  /** 本实例上一次被授予的租约代数（回声栅栏，可选）。 */
  leaseGeneration?: number;
  /** 对账间隔，发布器据此计算该实例的租约超时。 */
  pollMs?: number;
  /** 代理侧启用延迟；发布器计算租约时一并考虑，避免正常启用窗口被误判为失联。 */
  applyDelayMs?: number;
  pid: number;
  port: number;
  baseUrl?: string;
  applied: AppliedConfig;
  cache: ProxyCacheReport;
  stats: ProxyStats;
  uptimeMs: number;
}

/** 发布器 -> 代理 的控制命令。幂等：代理按 configVersion 去重。 */
export type ControlCommand =
  | {
      kind: 'apply';
      /** 要原子切换到的完整配置。 */
      config: AppliedConfig;
      batchIndex: number;
    }
  | {
      kind: 'rollback';
      /** 发布前基线配置（原样保留其版本标识）。 */
      config: AppliedConfig;
    }
  | { kind: 'none' };

export interface HeartbeatResponse {
  command: ControlCommand;
  invalidations: InvalidationRecord[];
  serverTime: number;
  /** 本次心跳是否被授予 active 角色（同一 proxyId 只允许一份接业务请求）。 */
  role: ProxyRole;
  /** 该代理当前持有的租约代数；被继任者顶替后旧实例的代数不再增长。 */
  leaseGeneration: number;
  /** 为 true 时表示本实例不是当前 active 实例，命令被冻结（仍会收到失效边界）。 */
  fenced: boolean;
  /** 是否是当前 active 实例。 */
  isActive: boolean;
  /** 当前 active 实例的 instanceId（不含其他全能信息，仅用于对账/排障）。 */
  activeInstanceId?: string;
  /**
   * 发布器最后一次采纳的配置（上一任 active 实例实际生效的配置，持久化）。
   * active 继任实例在首个请求前据此恢复路由与 TTL；待命实例忽略它。
   */
  lastAcceptedConfig?: AppliedConfig | null;
}

/**
 * 发布器内存中的代理登记（每个 proxyId 对应一条“当前 active 实例”的记录）。
 * 重启后由代理心跳重建；持久化的租约表（PublisherState.proxyLeases）负责跨重启的前后任判定。
 */
export interface ProxyRegistryEntry {
  proxyId: string;
  /** 当前 active 实例标识；同一 proxyId 只有这一个是 active。 */
  instanceId?: string;
  /** 当前租约代数（每次换任/发布器启动都会推进）。 */
  leaseGeneration?: number;
  /** 当前租约到期时间（活跃实例按心跳续租；过期后任何实例都可接班）。 */
  leaseExpiresAt?: number;
  /** 最后一次被授予 active 的时间。 */
  activeSince?: number;
  /** 该实例最后一次心跳（含被冻结的迟到心跳）的时间。 */
  lastSeen: number;
  /** 最后一次以 active 身份心跳的时间，用于 /admin 的 online 判定。 */
  lastActiveSeen?: number;
  /** 最近一次被采纳（active）上报的实际配置与缓存。 */
  applied: AppliedConfig | null;
  cache: ProxyCacheReport | null;
  stats: ProxyStats | null;
  uptimeMs?: number;
  pid?: number;
  port?: number;
  baseUrl?: string;
  online: boolean;
  /** 管理面序列化时附加：距上次心跳毫秒数。 */
  lastSeenAgoMs?: number;
}

/** 发布器持久化的代理租约（发布器重启后据此区分前后任）。 */
export interface ProxyLeaseRecord {
  proxyId: string;
  /** 当前 active 实例标识。 */
  activeInstanceId: string | null;
  /** 当前活跃实例的进程启动时间与 pid，用于重启后判断“还是不是同一个进程”。 */
  activeInstanceStartedAt?: number;
  activePid?: number;
  /** 当前活跃实例的服务地址：发布器据此探测“在任实例是否还活着”。 */
  activeBaseUrl?: string;
  /** 租约代数：只增不减。 */
  generation: number;
  /** 租约到期时间；发布器停机不影响租约本身（代理在任期间继续服务）。 */
  leaseExpiresAt: number;
  /** 最近一次被采纳的心跳时间。 */
  lastActiveSeen?: number;
  /** 最近一次被授予 active 的时间。 */
  activeSince?: number;
  /** 发布器最后一次采纳（active 实例实际上报）的完整配置；继任者据此在首个请求前恢复路由与 TTL。 */
  config?: AppliedConfig | null;
  /** 这是哪一次发布器进程授予的租约（用于重启后区分前后任，不对外暴露）。 */
  bootId?: string;
}

/** 发布器持久化状态。 */
export interface PublisherState {
  version: 1;
  nextReleaseSeq: number;
  nextEpoch: number;
  bootCount: number;
  releases: ReleaseRecord[];
  invalidations: InvalidationRecord[];
  /** 代理 active 租约表（同一 proxyId 的前后任判定，跨发布器重启保留）。 */
  proxyLeases: Record<string, ProxyLeaseRecord>;
  createdAt: number;
}

export interface ReadRecord {
  at: string;
  path: string;
  assetId: string | null;
  /** HIT / MISS / STALE / NO_ROUTE / ERROR */
  cache: string;
  revision: number | null;
  ageMs: number;
  durationMs: number;
  configVersion: string;
}
