import { collector, type CollectionPlan } from './gc.js';
import { prepareSocket } from './socket.js';
import { transfers } from './images/transfer.js';
import { layers } from './images/layers.js';
import { Mounts } from './mounts.js';
import { Tasks } from './tasks.js';
import { listenForEvents } from './ttrpc.js';
import * as grpc from '@grpc/grpc-js';
import { chmod, mkdir } from 'node:fs/promises';
import { dirname, resolve, join } from 'node:path';
import { socketPath } from './protocol.js';
import { check, type Handlers } from './common.js';
import { Store } from './store.js';
import { Content } from './content.js';
import { Events } from './events.js';
import { Snapshots } from './snapshots.js';
import { metadata } from './metadata.js';
import { health, Dispatcher } from './dispatch.js';

export interface ServerOptions {
  address: string;
  root: string;
  state?: string;
  runtime?: boolean;
  maxLayerBytes?: number;
  debug?: (message: string) => void;
}
export interface ContainerdServer extends AsyncDisposable {
  readonly address: string;
  readonly root: string;
  readonly state: string;
  collectGarbage(namespace: string, options?: { dryRun?: boolean }): Promise<CollectionPlan>;
  close(): Promise<void>;
}

export async function startContainerd(options: ServerOptions): Promise<ContainerdServer> {
  const root = resolve(options.root);
  const address = socketPath(options.address);
  const state = resolve(options.state ?? join(root, 'state'));
  for (const dir of [root, state, dirname(address)]) await mkdir(dir, { recursive: true, mode: 0o700 });
  const db = new Store(root);
  const server = new grpc.Server({ 'grpc.max_receive_message_length': 16 * 1024 * 1024 });
  const dispatcher = new Dispatcher(db, options.debug);
  let closeEvents: (() => void) | undefined;
  let closing: Promise<void> | undefined;
  const shutdown = async () => {
    dispatcher.stop.abort();
    server.forceShutdown();
    await Promise.allSettled([...dispatcher.pending]);
    closeEvents?.();
    db.close();
  };
  const close = () => (closing ??= shutdown());
  try {
    await prepareSocket(address);
    const events = new Events();
    const content = new Content(db, events);
    content.recover();
    const snapshots = new Snapshots(db, events);
    await snapshots.cleanup();
    const runtime = options.runtime !== false;
    const mounts = new Mounts(db, snapshots, state);
    if (runtime) await mounts.recover();
    const endpoint = join(state, 'events.sock');
    if (runtime) {
      check(endpoint !== address, 'Use a different address for gRPC and shim events');
      await prepareSocket(endpoint);
      closeEvents = await listenForEvents(endpoint, events);
    }
    const collect = collector(db, content, snapshots, events, runtime ? mounts : undefined);
    const collectGarbage = (ns: string, opts?: { dryRun?: boolean }) => {
      check(!closing, 'Server is closing', grpc.status.UNAVAILABLE);
      const work = collect(ns, opts);
      const settled = work.then(
        () => {},
        () => {},
      );
      dispatcher.pending.add(settled);
      void settled.finally(() => dispatcher.pending.delete(settled));
      return work;
    };
    const handlers: Handlers = {
      ...metadata(db, events, runtime, ns => collect(ns, { dryRun: false })),
      ...events.handlers(),
      ...content.handlers(),
      ...snapshots.handlers(),
      ...(runtime ? mounts.handlers() : {}),
      ...transfers(address),
      ...layers(db, content, snapshots, options.maxLayerBytes ?? 8 * 1024 ** 3),
      ...(runtime ? new Tasks(db, state, address, endpoint, options.debug).handlers() : {}),
    };
    dispatcher.register(server, { ...handlers, ...health(handlers) });
    await new Promise<void>((ok, fail) =>
      server.bindAsync('unix:' + address, grpc.ServerCredentials.createInsecure(), error =>
        error ? fail(error) : ok(),
      ),
    );
    await chmod(address, 0o600);
    return { root, state, address, close, collectGarbage, [Symbol.asyncDispose]: close };
  } catch (error) {
    await close();
    throw error;
  }
}
