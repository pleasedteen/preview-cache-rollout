import { createHash } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type {
  LedgerGap,
  LedgerRecord,
  LedgerStats,
  ReadLedgerBatch,
  ReadLedgerAck,
  StoredLedgerRecord,
} from '../shared/types.ts';
import { readJsonFile, writeJsonAtomicSync } from '../shared/util.ts';

interface LedgerStateFile {
  version: 1;
  /** key = LedgerRecord.id（`${proxyId}#${seq}`），稳定幂等键。 */
  records: Record<string, StoredLedgerRecord>;
  /** key = LedgerGap.id。 */
  gaps: Record<string, LedgerGap>;
  stats: LedgerStats;
}

function freshStats(): LedgerStats {
  return {
    ingestRequests: 0,
    recordsReceived: 0,
    recordsArchived: 0,
    duplicates: 0,
    gapsReceived: 0,
    perProxy: {},
  };
}

function freshState(): LedgerStateFile {
  return { version: 1, records: {}, gaps: {}, stats: freshStats() };
}

/**
 * 发布器读取台账存储：
 * - 所有代理上报的明细按稳定记录 id 归档到 read-ledger.json，每次批次后同步原子落盘，
 *   发布器重启后仍可按代理查询实际接入版本 / 素材修订 / 命中或回源结果；
 * - 同一 id 的重传（回执丢失后代理重发）只归档一次，重复计入 duplicates；
 * - 代理 spool 溢出产生的 seq 区间 gap 同样持久化，恢复同步后可查询丢失区间。
 */
export class LedgerStore {
  readonly file: string;
  private readonly state: LedgerStateFile;

  constructor(dataDir: string) {
    mkdirSync(dataDir, { recursive: true });
    this.file = join(dataDir, 'read-ledger.json');
    const loaded = readJsonFile<LedgerStateFile>(this.file);
    this.state =
      loaded && loaded.version === 1 && loaded.records && loaded.gaps && loaded.stats
        ? { ...freshState(), ...loaded, stats: { ...freshStats(), ...loaded.stats } }
        : freshState();
    // 兼容旧文件缺少 perProxy 等字段。
    this.state.stats.perProxy ??= {};
  }

  save(): void {
    writeJsonAtomicSync(this.file, this.state);
  }

  /** 幂等接收一个台账批次；返回给代理的确认。整批处理完后落盘一次。 */
  ingest(batch: ReadLedgerBatch, now: number = Date.now()): ReadLedgerAck {
    const proxyId = typeof batch.proxyId === 'string' && batch.proxyId ? batch.proxyId : 'unknown';
    const records = Array.isArray(batch.records) ? batch.records : [];
    const gaps = Array.isArray(batch.gaps) ? batch.gaps : [];
    const stats = this.state.stats;
    stats.ingestRequests += 1;
    stats.recordsReceived += records.length;

    const pp = (stats.perProxy[proxyId] ??= {
      ingestRequests: 0,
      recordsArchived: 0,
      duplicates: 0,
      gaps: 0,
      lastAt: now,
    });
    pp.ingestRequests += 1;
    pp.lastAt = now;

    let archived = 0;
    let duplicates = 0;
    let lastSeq = 0;
    for (const raw of records) {
      if (!raw || typeof raw !== 'object') continue;
      const rec = this.normalizeRecord(raw as Partial<LedgerRecord>, proxyId, now);
      if (!rec) continue;
      lastSeq = Math.max(lastSeq, rec.seq);
      const key = rec.id;
      if (this.state.records[key]) {
        // 回执丢失导致的重传：同一稳定 id 已归档，只计数不去重覆盖。
        duplicates += 1;
        stats.duplicates += 1;
        pp.duplicates += 1;
        continue;
      }
      this.state.records[key] = { ...rec, proxyId: rec.proxyId || proxyId, receivedAt: now };
      archived += 1;
      stats.recordsArchived += 1;
      pp.recordsArchived += 1;
    }

    let gapsAccepted = 0;
    for (const gap of gaps) {
      if (!gap || typeof gap.id !== 'string') continue;
      if (this.state.gaps[gap.id]) continue;
      this.state.gaps[gap.id] = { ...gap, proxyId: gap.proxyId || proxyId };
      gapsAccepted += 1;
      stats.gapsReceived += 1;
      pp.gaps += 1;
    }

    this.save();
    return {
      ok: true,
      proxyId,
      lastSeq,
      recordsReceived: records.length,
      recordsArchived: archived,
      duplicates,
      gapsAccepted,
      serverTime: now,
    };
  }

  /**
   * 规范化一条入站台账记录：本仓库代理始终带 id/seq；对只给 ReadRecord 形状的
   * 调用方（或未来的其他上报端），补出稳定幂等键——相同载荷重传仍落到同一 key。
   */
  private normalizeRecord(raw: Partial<LedgerRecord>, proxyId: string, now: number): LedgerRecord | null {
    const atMs =
      typeof raw.atMs === 'number' && Number.isFinite(raw.atMs)
        ? raw.atMs
        : typeof raw.at === 'string'
          ? Date.parse(raw.at)
          : now;
    const seq = typeof raw.seq === 'number' && Number.isFinite(raw.seq) ? raw.seq : 0;
    const record: LedgerRecord = {
      at: typeof raw.at === 'string' ? raw.at : new Date(now).toISOString(),
      path: typeof raw.path === 'string' ? raw.path : '',
      assetId: typeof raw.assetId === 'string' ? raw.assetId : null,
      cache: typeof raw.cache === 'string' ? raw.cache : 'UNKNOWN',
      revision: typeof raw.revision === 'number' ? raw.revision : null,
      ageMs: typeof raw.ageMs === 'number' ? raw.ageMs : 0,
      durationMs: typeof raw.durationMs === 'number' ? raw.durationMs : 0,
      configVersion: typeof raw.configVersion === 'string' ? raw.configVersion : 'unknown',
      targetVersion: typeof raw.targetVersion === 'string' ? raw.targetVersion : undefined,
      id: '',
      proxyId: typeof raw.proxyId === 'string' && raw.proxyId ? raw.proxyId : proxyId,
      seq,
      atMs: Number.isFinite(atMs) ? atMs : now,
    };
    if (typeof raw.id === 'string' && raw.id) {
      record.id = raw.id;
      if (record.seq === 0) {
        const m = raw.id.match(/#(\d+)$/);
        if (m) record.seq = Number(m[1]);
      }
    } else if (record.seq > 0) {
      record.id = `${record.proxyId}#${record.seq}`;
    } else {
      const canonical = JSON.stringify([
        record.path, record.cache, record.assetId, record.revision,
        record.configVersion, record.at, record.atMs, record.durationMs,
      ]);
      const h = createHash('sha1').update(canonical).digest('hex').slice(0, 12);
      record.id = `${record.proxyId}#h${h}`;
      record.seq = Number.parseInt(h.slice(0, 8), 16);
    }
    return record;
  }

  /** 按代理查询台账（默认最新在前），附带该代理的溢出区间。 */
  query(
    proxyId: string,
    opts: { limit?: number; order?: 'asc' | 'desc' } = {},
  ): { total: number; reads: StoredLedgerRecord[]; gaps: LedgerGap[] } {
    const limit = Math.min(Math.max(Number(opts.limit ?? 500) || 500, 1), 5_000);
    const order = opts.order === 'asc' ? 'asc' : 'desc';
    const reads = Object.values(this.state.records)
      .filter((r) => r.proxyId === proxyId)
      .sort((a, b) => (a.seq - b.seq) || (a.atMs - b.atMs));
    const gaps = Object.values(this.state.gaps)
      .filter((g) => g.proxyId === proxyId)
      .sort((a, b) => a.firstSeq - b.firstSeq);
    const page = order === 'desc' ? reads.slice(-limit).reverse() : reads.slice(0, limit);
    return { total: reads.length, reads: page, gaps };
  }

  proxySummary(proxyId: string): {
    proxyId: string;
    recordCount: number;
    minSeq: number | null;
    maxSeq: number | null;
    gapCount: number;
    missingRanges: Array<{ firstSeq: number; lastSeq: number; lostCount: number }>;
    stats: LedgerStats['perProxy'][string] | null;
  } {
    const mine = Object.values(this.state.records).filter((r) => r.proxyId === proxyId);
    const seqs = mine.map((r) => r.seq);
    const gaps = Object.values(this.state.gaps)
      .filter((g) => g.proxyId === proxyId)
      .sort((a, b) => a.firstSeq - b.firstSeq);
    return {
      proxyId,
      recordCount: mine.length,
      minSeq: seqs.length ? Math.min(...seqs) : null,
      maxSeq: seqs.length ? Math.max(...seqs) : null,
      gapCount: gaps.length,
      missingRanges: gaps.map((g) => ({ firstSeq: g.firstSeq, lastSeq: g.lastSeq, lostCount: g.lostCount })),
      stats: this.state.stats.perProxy[proxyId] ?? null,
    };
  }

  stats(): LedgerStats {
    return this.state.stats;
  }

  proxyIds(): string[] {
    const ids = new Set<string>([
      ...Object.values(this.state.records).map((r) => r.proxyId),
      ...Object.values(this.state.gaps).map((g) => g.proxyId),
      ...Object.keys(this.state.stats.perProxy),
    ]);
    return [...ids].sort();
  }
}
