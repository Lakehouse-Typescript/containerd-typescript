import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startContainerd, ContainerdClient } from '../dist/index.js';

export async function setup(t, options = {}) {
  const dir = await mkdtemp(join(tmpdir(), 'cts-test-'));
  const address = join(dir, 's');
  const config = { address, root: join(dir, 'root'), state: join(dir, 'state'), ...options };
  const app = { dir, config, address, log: [] };
  async function start() {
    app.server = await startContainerd({ ...config, debug: message => app.log.push(message) });
    app.client = new ContainerdClient({ address, timeoutMs: 30000 });
  }
  async function stop() {
    app.client?.close();
    await app.server?.close();
  }
  t.after(async () => {
    await stop();
    await rm(dir, { recursive: true, force: true });
  });
  app.restart = async () => {
    await stop();
    await start();
  };
  await start();
  return app;
}
export const code = n => e => e.code === n;
export async function collect(stream) {
  const out = [];
  for await (const item of stream) out.push(item);
  return out;
}
export async function waitFor(fn) {
  for (let i = 0; i < 300; i++) {
    if (await fn()) return;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw new Error('Condition timed out');
}
