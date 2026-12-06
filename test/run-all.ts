import { report } from './assert.ts';
import { Harness } from './harness.ts';
import { runBatchSuite } from './suites/batch-rollout.ts';
import { runTakeoverSuite } from './suites/takeover.ts';
import { runInvalidationSuite } from './suites/invalidation.ts';
import { runImmediateInvalidationSuite } from './suites/immediate-invalidation.ts';

async function main(): Promise<void> {
  const startedAt = Date.now();
  const h = new Harness();
  let bootstrapFailed = false;

  try {
    await h.bootstrap();
    console.log(`测试栈已启动：runDir=${h.runDir}`);
    console.log(`  upstream  = ${h.upstreamUrl}`);
    console.log(`  publisher = ${h.publisherUrl}`);
    console.log(`  proxies   = p1/p2/p3（日志在 ${h.logsDir}）`);

    const suites: Array<{ name: string; fn: (h: Harness) => Promise<void> }> = [
      { name: '分批切版', fn: runBatchSuite },
      { name: '故障接手', fn: runTakeoverSuite },
      { name: '缓存失效', fn: runInvalidationSuite },
      { name: '即时失效', fn: runImmediateInvalidationSuite },
    ];

    for (const suite of suites) {
      try {
        await suite.fn(h);
      } catch (err) {
        report.ok(`套件【${suite.name}】未抛出未处理异常`, false, (err as Error).stack ?? String(err));
        console.error(`\n[runner] 套件 ${suite.name} 异常:\n`, err);
        console.log('\n' + h.dumpLogs());
      } finally {
        report.endGroup();
      }
    }
  } catch (err) {
    bootstrapFailed = true;
    console.error('[runner] 测试栈引导失败:', err);
    console.log(h.dumpLogs());
  } finally {
    await h.stopAll().catch(() => undefined);
  }

  const { ok, elapsedMs } = report.finish();
  const budgetMs = 80_000;
  const withinBudget = elapsedMs < budgetMs;
  console.log(`80 秒预算检查: ${withinBudget ? 'PASS' : 'FAIL'}（${(elapsedMs / 1000).toFixed(1)}s / 80s，引导+全部套件总墙钟 ${((Date.now() - startedAt) / 1000).toFixed(1)}s）`);

  if (!ok || bootstrapFailed || !withinBudget) {
    console.error('\n测试未全部通过。失败时可查看上述服务日志目录中的日志。');
    process.exit(1);
  }
  console.log('\n全部测试通过 ✅');
  process.exit(0);
}

main().catch((err) => {
  console.error('runner fatal:', err);
  process.exit(2);
});
