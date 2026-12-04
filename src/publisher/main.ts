import { mkdirSync } from 'node:fs';
import { PublisherStore } from './store.ts';
import { LedgerStore } from './ledger.ts';
import { createPublisherServer } from './server.ts';
import { parseArgs, writeJsonAtomic } from '../shared/util.ts';

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const port = Number(args.port ?? 8787);
  const dataDir = typeof args['data-dir'] === 'string' ? args['data-dir'] : './.run/publisher';
  const portFile = typeof args['port-file'] === 'string' ? args['port-file'] : undefined;

  mkdirSync(dataDir, { recursive: true });
  const store = new PublisherStore(dataDir);
  const ledger = new LedgerStore(dataDir);
  const handle = createPublisherServer(store, ledger);
  const server = await handle.start(port);
  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : port;
  if (portFile) await writeJsonAtomic(portFile, { port: actualPort });

  console.log(`[publisher] control plane listening on http://127.0.0.1:${actualPort}`);
  console.log(`[publisher] state dir=${dataDir} bootCount=${store.state.bootCount} releases=${store.state.releases.length} ledgerRecords=${ledger.stats().recordsArchived}`);

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[publisher] received ${signal}, persisting state and exiting...`);
    store.save();
    ledger.save();
    server.close(() => process.exit(0));
    server.closeAllConnections?.();
    setTimeout(() => process.exit(0), 2_000).unref();
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  console.error('[publisher] fatal:', err);
  process.exit(1);
});
