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
  invalidations: InvalidationRecord[];
  createdAt: number;
}

export interface ReadRecord {
  /** ISO 时间戳（请求完成时刻）。 */
  at: string;
  path: string;
  assetId: string | null;
  /** HIT / MISS / STALE / NO_ROUTE / ERROR */
  cache: string;
  revision: number | null;
  ageMs: number;
  durationMs: number;
  /** 处理该请求时“接入”的配置版本快照——切版后才完成的慢请求仍归此版本。 */
  configVersion: string;
  /** 接入时配置的维护者版本标签快照（与 configVersion 同一份不可变引用）。 */
  targetVersion?: string;
}

/**
 * 代理上报给发布器的一条台账记录：在 ReadRecord 之上带代理内单调序号与稳定幂等键。
 * id 形如 `${proxyId}#${seq}`，回执丢失导致重传时发布器据此去重，只归档一次。
 */
export interface LedgerRecord extends ReadRecord {
  id: string;
  proxyId: string;
  /** 代理内单调递增序号（跨重启持久化）。 */
  seq: number;
  /** 记录创建的毫秒时间戳（排序/区间统计用）。 */
  atMs: number;
}

/**
 * 代理本地未确认 spool 溢出时被淘汰的序号区间。
 * 磁盘只保留最近 300 条未确认记录；更早被挤出的区间以 gap 形式随恢复同步上报，
 * 发布器持久化后即可按代理查询“丢失区间”。
 */
export interface LedgerGap {
  id: string;
  proxyId: string;
  firstSeq: number;
  lastSeq: number;
  lostCount: number;
  reason: 'spool-overflow';
  at: number;
}

/** 代理 -> 发布器的台账批量上报载荷（可随批次携带溢出区间标记）。 */
export interface ReadLedgerBatch {
  proxyId: string;
  records: LedgerRecord[];
  gaps?: LedgerGap[];
  sentAt?: number;
}

/** 发布器对台账批次的确认：整批已持久化（重复记录计入 duplicates）。 */
export interface ReadLedgerAck {
  ok: true;
  proxyId: string;
  lastSeq: number;
  recordsReceived: number;
  recordsArchived: number;
  duplicates: number;
  gapsAccepted: number;
  serverTime: number;
}

/** 发布器持久化的台账记录（附加归档时间）。 */
export interface StoredLedgerRecord extends LedgerRecord {
  receivedAt: number;
}

/** 发布器台账全局/每代理计数（用于运维与“空闲不再上传”验证）。 */
export interface LedgerStats {
  ingestRequests: number;
  recordsReceived: number;
  recordsArchived: number;
  duplicates: number;
  gapsReceived: number;
  perProxy: Record<
    string,
    {
      ingestRequests: number;
      recordsArchived: number;
      duplicates: number;
      gaps: number;
      lastAt: number;
    }
  >;
}
