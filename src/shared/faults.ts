// 测试用故障注入：在发布器心跳响应链路上模拟“响应丢失 / 响应延迟”。
// 仅被 /__test/faults 管理端点与 e2e 测试使用；正常运行（无规则）时零行为影响。
import type { ControlCommand } from './types.ts';

export type HeartbeatFaultMode = 'drop' | 'delay';

export interface HeartbeatFaultRule {
  id: string;
  /** 仅匹配该代理的心跳；缺省匹配所有代理。 */
  proxyId?: string;
  /** 仅匹配响应中该种类的命令；缺省匹配任意命令（含 none）。 */
  commandKind?: ControlCommand['kind'];
  /** drop = 直接销毁连接、响应不到达代理；delay = 持有响应 delayMs 后再发送。 */
  mode: HeartbeatFaultMode;
  delayMs: number;
  /** 剩余可命中次数；0 表示规则已耗尽（保留在列表中供观测）。 */
  remaining: number;
  /** 已命中次数。 */
  hits: number;
  createdAt: number;
  lastHitAt?: number;
}

export interface AddHeartbeatFaultInput {
  proxyId?: string;
  commandKind?: ControlCommand['kind'];
  mode: HeartbeatFaultMode;
  delayMs?: number;
  /** 命中多少次后自动耗尽，默认 1。 */
  times?: number;
}

/**
 * 极简故障规则表。规则按添加顺序匹配第一条仍有剩余次数且条件相符的规则；
 * 命中后由调用方 consume() 扣减。所有状态只在发布器进程内存中，重启即清空
 * （真实“网络故障”本来也不会跨发布器重启保留）。
 */
export class FaultManager {
  private rules: HeartbeatFaultRule[] = [];
  private seq = 0;

  add(input: AddHeartbeatFaultInput, now: number = Date.now()): HeartbeatFaultRule {
    if (input.mode !== 'drop' && input.mode !== 'delay') {
      throw new Error(`未知故障模式: ${String(input.mode)}`);
    }
    const times = Number.isFinite(input.times) && (input.times as number) > 0
      ? Math.floor(input.times as number)
      : 1;
    const rule: HeartbeatFaultRule = {
      id: `fault-${++this.seq}`,
      proxyId: typeof input.proxyId === 'string' && input.proxyId.trim() ? input.proxyId.trim() : undefined,
      commandKind: input.commandKind,
      mode: input.mode,
      delayMs: input.mode === 'delay' ? Math.max(0, Number(input.delayMs) || 0) : 0,
      remaining: times,
      hits: 0,
      createdAt: now,
    };
    this.rules.push(rule);
    return rule;
  }

  list(): HeartbeatFaultRule[] {
    return this.rules.map((r) => ({ ...r }));
  }

  reset(): void {
    this.rules = [];
  }

  remove(id: string): boolean {
    const before = this.rules.length;
    this.rules = this.rules.filter((r) => r.id !== id);
    return this.rules.length < before;
  }

  /** 返回第一条匹配且仍可命中的规则（不扣次数）。 */
  match(proxyId: string, command: ControlCommand): HeartbeatFaultRule | null {
    for (const rule of this.rules) {
      if (rule.remaining <= 0) continue;
      if (rule.proxyId && rule.proxyId !== proxyId) continue;
      if (rule.commandKind && rule.commandKind !== command.kind) continue;
      return rule;
    }
    return null;
  }

  consume(rule: HeartbeatFaultRule, now: number = Date.now()): void {
    rule.remaining = Math.max(0, rule.remaining - 1);
    rule.hits += 1;
    rule.lastHitAt = now;
  }
}
