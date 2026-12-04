import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { LedgerGap, LedgerRecord, ReadRecord } from '../shared/types.ts';
import { readJsonFile, writeJsonAtomic } from '../shared/util.ts';

/**
 * 代理本地“未确认读取台账”的磁盘 spool。
 *
 * 语义（与需求一一对应）：
 * - 每条读取在请求完成时立即分配代理内单调 seq 与稳定 id（`${proxyId}#${seq}`），
 *   同时进入内存台账环（/ __proxy/reads）与本 spool；
 * - spool 只保存**尚未被发布器确认**的记录，磁盘上最多保留最近
 *   {@link LEDGER_PENDING_MAX}（300）条；发布器停机导致积压超过上限时，
 *   最旧的记录被挤出，并把被挤出的序号合并成连续的 {@link LedgerGap} 区间；
 * - gap 与幸存记录一起在恢复同步时上报，发布器持久化后即可查询溢出丢失区间；
 * - 状态原子落盘，代理进程重启（同一 --cache-dir / --id）后尚存记录与 gap 都能补报；
 * - 发布器确认成功后，仅移除“本次确实发出”的记录与 gap；回执丢失导致重传时，
 *   发布器按稳定 id 去重，同一记录只归档一次。
 */
export const LEDGER_PENDING_MAX = 300;

interface LedgerSpoolFile {
  version: 1;
  proxyId: string;
  /** 下一条记录将使用的 seq（从 1 开始，跨重启单调）。 */
  nextSeq: number;
  /** 未确认记录，按 seq 升序（最旧在前）。 */
  pending: LedgerRecord[];
  /** 因溢出被淘汰的序号区间（已上报确认后清除）。 */
  gaps: LedgerGap[];
  /** 进程生命周期内累计被溢出淘汰的记录数（观测用）。 */
  droppedTotal: number;
}

export interface LedgerSpoolSnapshot {
  records: LedgerRecord[];
  gaps: LedgerGap[];
}

export interface LedgerSpoolStatus {
  pending: number;
  gaps: number;
  droppedTotal: number;
  nextSeq: number;
  lastSeq: number;
  maxPending: number;
  file: string;
}

export class LedgerSpool {
  readonly file: string;
  private readonly proxyId: string;
  private state: LedgerSpoolFile;
  private persistTimer: ReturnType<typeof setTimeout> | null = null;
  private persistChain: Promise<void> = Promise.resolve();

  constructor(cacheDir: string, proxyId: string) {
    mkdirSync(cacheDir, { recursive: true });
    this.proxyId = proxyId;
    this.file = join(cacheDir, 'ledger-spool.json');
    const loaded = readJsonFile<LedgerSpoolFile>(this.file);
    this.state =
      loaded &&
      loaded.version === 1 &&
      loaded.proxyId === proxyId &&
      typeof loaded.nextSeq === 'number' &&
      Array.isArray(loaded.pending) &&
      Array.isArray(loaded.gaps)
        ? loaded
        : { version: 1, proxyId, nextSeq: 1, pending: [], gaps: [], droppedTotal: 0 };
  }

  /** 追加一条读取记录：分配序号/幂等键，执行 300 条上限淘汰与 gap 合并。 */
  append(read: ReadRecord): LedgerRecord {
    const seq = this.state.nextSeq++;
    const record: LedgerRecord = {
      ...read,
      id: `${this.proxyId}#${seq}`,
      proxyId: this.proxyId,
      seq,
      atMs: Date.now(),
    };
    this.state.pending.push(record);

    while (this.state.pending.length > LEDGER_PENDING_MAX) {
      const evicted = this.state.pending.shift()!;
      this.state.droppedTotal += 1;
      this.recordGap(evicted.seq);
    }

    this.schedulePersist();
    return record;
  }

  /** 把一个被淘汰的 seq 并入尾部连续区间（溢出按 seq 顺序发生）。 */
  private recordGap(seq: number): void {
    const gaps = this.state.gaps;
    const last = gaps[gaps.length - 1];
    if (last && last.lastSeq === seq - 1) {
      last.lastSeq = seq;
      last.lostCount += 1;
      last.id = `${this.proxyId}#gap-${last.firstSeq}-${last.lastSeq}`;
      return;
    }
    gaps.push({
      id: `${this.proxyId}#gap-${seq}-${seq}`,
      proxyId: this.proxyId,
      firstSeq: seq,
      lastSeq: seq,
      lostCount: 1,
      reason: 'spool-overflow',
      at: Date.now(),
    });
  }

  /** 取本次要发送的批次快照（数组副本，上传期间新追加的记录不受影响）。 */
  snapshot(): LedgerSpoolSnapshot {
    return { records: [...this.state.pending], gaps: [...this.state.gaps] };
  }

  /**
   * 发布器 200 确认后调用：只移除本次批次中实际发出的记录与 gap。
   * 上传期间新到达的请求（seq 更大）保留在 spool 中，下一批再传。
   */
  acknowledgeSent(records: LedgerRecord[], gaps: LedgerGap[]): void {
    if (records.length > 0) {
      const ids = new Set(records.map((r) => r.id));
      this.state.pending = this.state.pending.filter((r) => !ids.has(r.id));
    }
    if (gaps.length > 0) {
      const ids = new Set(gaps.map((g) => g.id));
      this.state.gaps = this.state.gaps.filter((g) => !ids.has(g.id));
    }
    this.schedulePersist();
  }

  status(): LedgerSpoolStatus {
    return {
      pending: this.state.pending.length,
      gaps: this.state.gaps.length,
      droppedTotal: this.state.droppedTotal,
      nextSeq: this.state.nextSeq,
      lastSeq: this.state.nextSeq - 1,
      maxPending: LEDGER_PENDING_MAX,
      file: this.file,
    };
  }

  /** 测试/运维直接读盘时的原始状态（harness 使用）。 */
  raw(): LedgerSpoolFile {
    return this.state;
  }

  /** 防抖落盘：高频请求时合并写；进程优雅退出前调用 flush 保证不丢。 */
  private schedulePersist(): void {
    if (this.persistTimer) clearTimeout(this.persistTimer);
    this.persistTimer = setTimeout(() => {
      this.persistTimer = null;
      this.persistChain = this.persistChain.then(() => this.persistNow()).catch(() => undefined);
    }, 80);
    // 不阻止进程退出。
    this.persistTimer.unref?.();
  }

  async flush(): Promise<void> {
    if (this.persistTimer) {
      clearTimeout(this.persistTimer);
      this.persistTimer = null;
    }
    await this.persistChain;
    await this.persistNow();
  }

  private async persistNow(): Promise<void> {
    await writeJsonAtomic(this.file, this.state).catch(() => undefined);
  }
}
