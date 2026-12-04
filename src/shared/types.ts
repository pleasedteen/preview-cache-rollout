// 共享领域模型与线上协议类型。
// 所有进程（上游 / 发布器 / 代理 / CLI / 测试）只依赖这里的结构。

/**
 * 离线/落后代理补账时，单次心跳最多下发的失效记录数。
 * 配合“每素材每轮只下发截至轮开始的最后一次失效”，保证心跳负载有上界，
 * 不会随完整失效历史增长。
 */
export const INVALIDATION_BATCH_LIMIT = 64;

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
  /** 启动后首次成功对账完成前，因不得命中未核实磁盘缓存而被拒绝（503）的请求数。 */
  gated: number;
}

/** 代理 -> 发布器 的心跳/上报。 */
export interface HeartbeatRequest {
  proxyId: string;
  pid: number;
  port: number;
  baseUrl?: string;
  applied: AppliedConfig;
  cache: ProxyCacheReport;
  stats: ProxyStats;
  uptimeMs: number;
  /**
   * 代理已持久化落实的失效进度：它所持有各素材失效水位（epoch）中的最大值。
   * 发布器只下发 epoch 严格大于该游标的失效，追平后心跳不再携带任何失效数据。
   * 旧代理缺省该字段时按 0 处理（等价于从头补账）。
   */
  invalidationAck?: number;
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

/**
 * 一次补账轮次下发给代理的失效批次。
 * 分批规则（在发布器侧、以该轮心跳开始时的状态计算）：
 * - 只包含 epoch 大于代理已确认游标的记录；
 * - 每个漏掉失效的素材最多保留一条——截至本轮开始时该素材的最后一次失效，
 *   同一素材在更早轮次之后、本轮之前的重复失效留到后续轮次；
 * - 整批最多 INVALIDATION_BATCH_LIMIT（64）条，剩余由后续心跳轮次续补；
 * - hasMore=true 表示发布器仍有未下发的失效历史，代理需要继续心跳补账。
 */
export interface InvalidationBatch {
  records: InvalidationRecord[];
  hasMore: boolean;
}

export interface HeartbeatResponse {
  command: ControlCommand;
  /** 本批次失效记录（追平且无新失效时为空数组，负载不随失效历史增长）。 */
  invalidations: InvalidationRecord[];
  /** 是否还有后续失效批次需要该代理继续补账。 */
  hasMoreInvalidations: boolean;
  serverTime: number;
}

/** 发布器内存中的代理登记表（重启后由代理心跳重建）。 */
export interface ProxyRegistryEntry {
  proxyId: string;
  pid?: number;
  port?: number;
  baseUrl?: string;
  lastSeen: number;
  applied: AppliedConfig | null;
  cache: ProxyCacheReport | null;
  stats: ProxyStats | null;
  uptimeMs?: number;
  online: boolean;
  /** 代理最近一次心跳确认的失效游标（已持久化落实的最大 epoch）。 */
  invalidationAck?: number;
  /** 最近一次心跳是否仍有失效批次待补。 */
  hasMoreInvalidations?: boolean;
  /** 管理面序列化时附加：距上次心跳毫秒数。 */
  lastSeenAgoMs?: number;
}

/** 发布器持久化状态。 */
export interface PublisherState {
  version: 1;
  nextReleaseSeq: number;
  nextEpoch: number;
  bootCount: number;
  releases: ReleaseRecord[];
  /** 完整失效历史（含同一素材的重复失效），只追加、不裁剪。 */
  invalidations: InvalidationRecord[];
  /**
   * 每个代理已确认的失效游标（持久化落实的最大 epoch）。
   * 权威进度仍以代理心跳上报为准；这里用于发布器重启后的可观测性与续补参照。
   */
  invalidationAcks: Record<string, number>;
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
