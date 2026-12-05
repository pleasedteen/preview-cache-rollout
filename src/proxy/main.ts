import { createServer } from 'node:http';
import { mkdirSync } from 'node:fs';
import { ProxyRuntime } from './runtime.ts';
import { parseArgs, writeJsonAtomic } from '../shared/util.ts';

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const proxyId = typeof args.id === 'string' ? args.id : undefined;
  if (!proxyId) {
    console.error('用法: proxy --id <代理id> [--port 9101] [--publisher http://127.0.0.1:8787] '
      + '[--upstream http://127.0.0.1:9100] [--cache-dir ./data/proxy-1] [--poll-ms 200] [--apply-delay-ms 0] [--port-file f]');
    process.exit(2);
  }
  const port = Number(args.port ?? 0);
  const publisherUrl = typeof args.publisher === 'string' ? args.publisher : 'http://127.0.0.1:8787';
  const upstreamUrl = typeof args.upstream === 'string' ? args.upstream : 'http://127.0.0.1:9100';
  const cacheDir = typeof args['cache-dir'] === 'string'
    ? args['cache-dir']
    : `./.run/proxy-${proxyId}`;
  const pollMs = Number(args['poll-ms'] ?? 200);
  const applyDelayMs = Number(args['apply-delay-ms'] ?? 0);
  const portFile = typeof args['port-file'] === 'string' ? args['port-file'] : undefined;

  mkdirSync(cacheDir, { recursive: true });
  const runtime = new ProxyRuntime({
    proxyId,
    port, // 若传 0，实际端口以监听结果为准（心跳里的 port 仅用于展示）
    publisherUrl,
    upstreamUrl,
    cacheDir,
    pollMs,
    applyDelayMs,
  });

  // 先完成一次对账（落实失效边界与待生效命令），再监听端口接流量。
  await runtime.start();

  const server = createServer((req, res) => {
    runtime.handle(req, res).catch((err) => {
      console.error(`[proxy ${proxyId}] request error:`, err);
      if (!res.headersSent) {
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: (err as Error).message }));
      }
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => resolve());
  });
  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : port;
  runtime.port = actualPort;
  runtime.baseUrl = `http://127.0.0.1:${actualPort}`;
  if (portFile) await writeJsonAtomic(portFile, { port: actualPort });

  console.log(`[proxy ${proxyId}] listening on http://127.0.0.1:${actualPort} cache=${cacheDir} poll=${pollMs}ms applyDelay=${applyDelayMs}ms`);
  console.log(`[proxy ${proxyId}] publisher=${publisherUrl} upstream=${upstreamUrl} initialConfig=${runtime.config.configVersion} instance=${runtime.instanceId.slice(0, 8)}`);
  // 端口确定后补报一次：让发布器尽快看到新实例（并据此判断是否接班）。
  void runtime.announce();

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[proxy ${proxyId}] received ${signal}, stopping...`);
    runtime.stop();
    server.close(() => process.exit(0));
    // 立即断开空闲/在途连接，避免 keep-alive 让 close 回调迟迟不触发；2s 兜底强制退出。
    server.closeAllConnections?.();
    setTimeout(() => process.exit(0), 2_000).unref();
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  console.error('[proxy] fatal:', err);
  process.exit(1);
});
