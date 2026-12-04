import { mkdirSync } from 'node:fs';
import { MockUpstream } from './upstream.ts';
import { parseArgs } from '../shared/util.ts';
import { writeJsonAtomic } from '../shared/util.ts';

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const port = Number(args.port ?? 9100);
  const dataDir = typeof args['data-dir'] === 'string' ? args['data-dir'] : './.run/upstream';
  const portFile = typeof args['port-file'] === 'string' ? args['port-file'] : undefined;
  const defaultDelayMs = Number(args['default-delay-ms'] ?? 0);
  const seedArg = typeof args.seed === 'string' ? args.seed : undefined;

  mkdirSync(dataDir, { recursive: true });
  const upstream = new MockUpstream({ dataDir, defaultDelayMs });

  // 可选的 --seed id=content,id=content 形式预置素材（演示用；测试自行调管理 API）。
  if (seedArg) {
    for (const pair of seedArg.split(',')) {
      const [id, ...rest] = pair.split('=');
      if (id && rest.length > 0) upstream.seed(id.trim(), rest.join('='));
    }
  }

  const server = await upstream.start(port);
  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : port;
  if (portFile) await writeJsonAtomic(portFile, { port: actualPort });
  console.log(`[upstream] mock upstream listening on http://127.0.0.1:${actualPort} (data=${dataDir})`);

  const shutdown = async (signal: string): Promise<void> => {
    console.log(`[upstream] received ${signal}, shutting down...`);
    await upstream.stop();
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));}

main().catch((err) => {
  console.error('[upstream] fatal:', err);
  process.exit(1);
});
