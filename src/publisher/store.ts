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
    invalidationAcks: {},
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
    // 旧版本状态文件没有补账游标表：补一个空表，代理下次心跳即从头续补。
    if (!this.state.invalidationAcks || typeof this.state.invalidationAcks !== 'object') {
      this.state.invalidationAcks = {};
    }
    if (!Array.isArray(this.state.invalidations)) this.state.invalidations = [];
    this.state.bootCount += 1;
    this.save();
  }

  save(): void {
    writeJsonAtomicSync(this.file, this.state);
  }
}
