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
import { once } from 'node:events';
import { definitions, socketPath } from './protocol.js';
import { check, identifier, RpcError, type Context, type Handlers } from './common.js';
import { Store } from './store.js';
import { Content } from './content.js';
import { Events } from './events.js';
import { Snapshots } from './snapshots.js';
import { metadata } from './metadata.js';
import { services } from './schema.js';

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

type Unary = grpc.ServerUnaryCall<object, object>;
type Stream = grpc.ServerWritableStream<object, object> | grpc.ServerDuplexStream<object, object>;
type Handler = (request: unknown, context: Context) => unknown;

function health(handlers: Handlers): Handlers {
  const names = new Set(['', 'grpc.health.v1.Health']);
  for (const key of Object.keys(handlers)) names.add(services.get(key.split('.')[0]!)!.fullName.slice(1));
  return {
    'Health.Check': ({ service }) => {
      check(names.has(service), 'Unknown service', grpc.status.NOT_FOUND);
      return { status: 'SERVING' };
    },
    async *'Health.Watch'({ service }, { signal }) {
      yield { status: names.has(service) ? 'SERVING' : 'SERVICE_UNKNOWN' };
      if (!signal.aborted)
        await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    },
  };
}

class Dispatcher {
  readonly pending = new Set<Promise<void>>();
  readonly stop = new AbortController();
  constructor(
    private readonly db: Store,
    private readonly debug?: (message: string) => void,
  ) {}
  register(server: grpc.Server, handlers: Handlers) {
    for (const [service, definition] of Object.entries(definitions)) {
      const implementation: grpc.UntypedServiceImplementation = {};
      for (const [method, spec] of Object.entries(definition)) {
        const key = (service + '.' + method) as keyof Handlers;
        const fn = handlers[key] as Handler | undefined;
        if (!fn) continue;
        const run = (call: Unary | Stream, callback?: grpc.sendUnaryData<object>) => {
          const work = this.dispatch(key, fn, call, callback);
          this.pending.add(work);
          void work.finally(() => this.pending.delete(work));
        };
        implementation[method] = spec.responseStream
          ? (call: Stream) => run(call)
          : (call: Unary, cb: grpc.sendUnaryData<object>) => run(call, cb);
      }
      if (Object.keys(implementation).length) server.addService(definition, implementation);
    }
  }

  private async dispatch(key: string, fn: Handler, call: Unary | Stream, callback?: grpc.sendUnaryData<object>) {
    const cancel = new AbortController();
    const signal = AbortSignal.any([cancel.signal, this.stop.signal]);
    (call as Unary).once('cancelled', () => cancel.abort());
    try {
      const ns = String(call.metadata.get('containerd-namespace')[0] ?? '');
      const lease = String(call.metadata.get('containerd-lease')[0] ?? '');
      if (!/^(Namespaces|Version|Health|Introspection)\.|^Events\.(Subscribe|Forward)$/.test(key)) {
        check(ns, 'Namespace is required', grpc.status.FAILED_PRECONDITION);
        identifier(ns);
        if (lease) this.db.get(ns, 'lease', lease);
      }
      this.debug?.(key + ' [' + ns + ']');
      const input = 'request' in call ? call.request : call.iterator({ destroyOnReturn: false });
      const result = fn(input, { ns, lease, signal });
      if (callback) return callback(null, (await result) as object);
      const stream = call as Stream;
      for await (const item of result as AsyncIterable<object>) {
        if (signal.aborted) break;
        if (!stream.write(item)) await once(stream, 'drain', { signal });
      }
      if (!call.cancelled) stream.end();
    } catch (error) {
      if (call.cancelled) return;
      const detail = error instanceof Error ? error.message : String(error);
      this.debug?.(key + ' failed: ' + detail);
      const failure =
        error instanceof RpcError
          ? error
          : new RpcError(signal.aborted ? grpc.status.CANCELLED : grpc.status.INTERNAL, detail);
      if (callback) callback(failure);
      else call.emit('error', failure);
    }
  }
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
