import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { PublisherState } from '../shared/types.ts';
import { readJsonFile, writeJsonAtomicSync } from '../shared/util.ts';

function freshState(): PublisherState {
  return {
    version: 1,
    nextReleaseSeq: 0,
    nextEpoch: 0,
    bootCount: 0,
    releases: [],
    invalidations: [],
    proxyLeases: {},
    createdAt: Date.now(),
  };
}

/** 发布器状态的磁盘存储：每次状态变更同步原子落盘。 */
export class PublisherStore {
  readonly file: string;
  readonly state: PublisherState;

  constructor(dataDir: string) {
    mkdirSync(dataDir, { recursive: true });
    this.file = join(dataDir, 'publisher-state.json');
    const loaded = readJsonFile<PublisherState>(this.file);
    this.state = loaded && loaded.version === 1 && Array.isArray(loaded.releases)
      ? loaded
      : freshState();
    // 兼容旧状态文件：补上租约表，保证跨版本重启也能区分代理前后任。
    if (!this.state.proxyLeases || typeof this.state.proxyLeases !== 'object') {
      this.state.proxyLeases = {};
    }
    this.state.bootCount += 1;
    this.save();
  }

  save(): void {
    writeJsonAtomicSync(this.file, this.state);
  }
}
