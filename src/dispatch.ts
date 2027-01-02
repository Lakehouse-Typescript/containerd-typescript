import * as grpc from '@grpc/grpc-js';
import { once } from 'node:events';
import { definitions } from './protocol.js';
import { check, identifier, RpcError, type Context, type Handlers } from './common.js';
import { Store } from './store.js';
import { services } from './schema.js';

type Unary = grpc.ServerUnaryCall<object, object>;

type Stream = grpc.ServerWritableStream<object, object> | grpc.ServerDuplexStream<object, object>;

type Handler = (request: unknown, context: Context) => unknown;

export function health(handlers: Handlers): Handlers {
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

export class Dispatcher {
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
