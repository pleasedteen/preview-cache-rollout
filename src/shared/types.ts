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
  /**
   * 可选的批次预热开关（默认 false，沿用现有“直接下发切换命令”的流程）。
   * 开启后，当前批每台代理必须先按目标路由的 TTL 备齐全部素材，
   * 引擎才会向批内任何一台下发切换命令；预热不改变代理当前生效配置。
   */
  preheat?: boolean;
}

/** 预热目标条目：同一素材被多条路由引用时只保留最严格（最小）的 TTL。 */
export interface PreheatItem {
  assetId: string;
  ttlSeconds: number;
}

/** 代理在心跳里上报的单个预热条目实况。 */
export interface PreheatItemReport extends PreheatItem {
  ready: boolean;
  fetchedAt: number | null;
  ageMs: number | null;
  revision: number | null;
}

/** 代理 -> 发布器 的预热进度上报（随每次心跳携带）。 */
export interface ProxyPreheatReport {
  /** 预热针对的目标配置版本键；与代理当前生效版本不同时预热才有意义。 */
  configVersion: string;
  /** 全部条目是否都已备齐、仍在 TTL 内，且已追平代理已知的失效水位。 */
  ready: boolean;
  /** 后台预热轮询是否正在运行。 */
  running: boolean;
  /** 代理本地失效水位是否已追平其已知的全部失效边界（跨条目汇总）。 */
  watermarksAhead: boolean;
  items: PreheatItemReport[];
}

/** 发布器持久化的单代理预热状态（发布器重启后由后续心跳重新校正）。 */
export interface ProxyPreheatState {
  configVersion: string;
  ready: boolean;
  /** 最近一次收到该代理预热上报的时间（离线闸门判定）。 */
  updatedAt: number;
  commandedAt?: number;
  readyAt?: number;
  lastReport: ProxyPreheatReport | null;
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
  /** 仅预热发布使用：该代理最近一次预热进度（持久化，重启后等心跳重新校正）。 */
  preheatState: ProxyPreheatState | null;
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
  /** 若代理正在/已完成某个预热任务，在此上报逐素材进度；无任务时为 null。 */
  preheat: ProxyPreheatReport | null;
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
  | {
      kind: 'preheat';
      /** 预热针对的目标配置版本键（与 apply 目标一致，便于代理去重/续跑）。 */
      configVersion: string;
      batchIndex: number;
      /** 去重后的预热素材清单（每素材取最严格 TTL）。 */
      items: PreheatItem[];
    }
  | { kind: 'none' };

export interface HeartbeatResponse {
  command: ControlCommand;
  invalidations: InvalidationRecord[];
  serverTime: number;
  /**
   * 仅预热发布、且心跳代理正处于当前开放批次时给出：
   * 目标配置版本 + 去重预热清单 + 每个素材当前的全局失效水位。
   * 代理据此把“已见到但尚未落实”的失效边界也计入未就绪，杜绝旧副本越过闸门。
   */
  preheat?: {
    configVersion: string;
    batchIndex: number;
    items: PreheatItem[];
    /** assetId -> 发布器侧当前最新失效 epoch。 */
    watermarks: Record<string, number>;
  };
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
  preheat: ProxyPreheatReport | null;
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
