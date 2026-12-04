// 极简可读测试报告器：不依赖任何测试框架。

export interface FailureRecord {
  group: string;
  name: string;
  detail: string;
}

class Reporter {
  passed = 0;
  failed = 0;
  readonly failures: FailureRecord[] = [];
  private groupName = '';
  private groupChecks = 0;
  private groupPassed = 0;
  readonly startedAt = Date.now();

  group(name: string): void {
    this.groupName = name;
    this.groupChecks = 0;
    this.groupPassed = 0;
    console.log(`\n${'='.repeat(72)}`);
    console.log(`▶ ${name}`);
    console.log('='.repeat(72));
  }

  endGroup(): void {
    console.log(`  —— ${this.groupName}: ${this.groupPassed}/${this.groupChecks} 通过`);
  }

  ok(name: string, cond: boolean, detail = ''): void {
    this.groupChecks += 1;
    if (cond) {
      this.passed += 1;
      this.groupPassed += 1;
      console.log(`  ✓ ${name}`);
    } else {
      this.failed += 1;
      this.failures.push({ group: this.groupName, name, detail });
      console.log(`  ✗ ${name}${detail ? `\n      ${detail}` : ''}`);
    }
  }

  eq<T>(name: string, actual: T, expected: T): void {
    const a = JSON.stringify(actual);
    const e = JSON.stringify(expected);
    this.ok(name, a === e, `期望 ${e}，实际 ${a}`);
  }

  true(name: string, value: unknown, detail = ''): void {
    this.ok(name, Boolean(value), detail || `真值检查失败: ${JSON.stringify(value)}`);
  }

  finish(): { ok: boolean; elapsedMs: number } {
    const elapsedMs = Date.now() - this.startedAt;
    console.log(`\n${'#'.repeat(72)}`);
    console.log(`测试结果: ${this.passed} 通过 / ${this.failed} 失败，总耗时 ${(elapsedMs / 1000).toFixed(1)}s`);
    if (this.failures.length > 0) {
      console.log('\n失败项:');
      for (const f of this.failures) {
        console.log(`  [${f.group}] ${f.name}${f.detail ? ` — ${f.detail}` : ''}`);
      }
    }
    console.log('#'.repeat(72));
    return { ok: this.failed === 0, elapsedMs };
  }
}

export const report = new Reporter();
