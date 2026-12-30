import * as grpc from '@grpc/grpc-js';
import { randomUUID } from 'node:crypto';
import { errorMonitor } from 'node:events';
import type { RPC, ContentWriteContentResponse } from './api.js';
import { methods, socketPath, type Method, type Request, type Response } from './protocol.js';
export { ociSpec, pack, unpack } from './protocol.js';
export type { Method, Request, Response, Input } from './protocol.js';
export type * from './api.js';
export { status } from '@grpc/grpc-js';

type TypedIterator<T> = { [Symbol.asyncIterator](): AsyncIterableIterator<T> };
export type ResponseStream<T> = Omit<grpc.ClientReadableStream<T>, typeof Symbol.asyncIterator> & TypedIterator<T>;
export type DuplexStream<I, O> = Omit<grpc.ClientDuplexStream<I, O>, typeof Symbol.asyncIterator> &
  TypedIterator<O>;

export interface ClientOptions {
  address?: string;
  namespace?: string;
  lease?: string;
  timeoutMs?: number;
}
export interface CallOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
  lease?: string;
  namespace?: string;
}

function preserveReason(error: grpc.ServiceError, signal?: AbortSignal) {
  if (error.code === grpc.status.CANCELLED && signal?.aborted) {
    Object.defineProperty(error, 'cause', { value: signal.reason, configurable: true, writable: true });
  }
}

function cancelOnAbort(
  call: grpc.ClientUnaryCall | grpc.ClientReadableStream<unknown> | grpc.ClientDuplexStream<unknown, unknown>,
  signal?: AbortSignal,
) {
  if (!signal) return;
  // Unary calls deliver errors to their callback. Streams emit them before status.
  if ('readable' in call) {
    const onError = (error: grpc.ServiceError) => preserveReason(error, signal);
    call.once(errorMonitor, onError);
    call.once('status', () => call.removeListener(errorMonitor, onError));
  }
  const cancel = () => call.cancel();
  if (signal.aborted) return cancel();
  signal.addEventListener('abort', cancel, { once: true });
  call.once('status', () => signal.removeEventListener('abort', cancel));
}

export class ContainerdClient implements Disposable {
  private readonly connection: grpc.Client;
  readonly address: string;
  readonly namespace: string;
  readonly lease?: string;
  readonly timeoutMs?: number;
  constructor(options: ClientOptions = {}) {
    this.address = socketPath(
      options.address ?? process.env.CONTAINERD_ADDRESS ?? '/run/containerd/containerd.sock',
    );
    this.namespace = options.namespace ?? process.env.CONTAINERD_NAMESPACE ?? 'default';
    this.lease = options.lease;
    this.timeoutMs = options.timeoutMs;
    this.connection = new grpc.Client('unix:' + this.address, grpc.credentials.createInsecure(), {
      'grpc.max_receive_message_length': 16 * 1024 * 1024,
    });
  }

  close() {
    this.connection.close();
  }
  [Symbol.dispose]() {
    this.close();
  }

  private settings(key: keyof RPC, opts: CallOptions) {
    const method = methods.get(key);
    if (!method) throw new Error('Unknown RPC ' + key);
    const md = new grpc.Metadata();
    const lease = opts.lease ?? this.lease;
    md.set('containerd-namespace', opts.namespace ?? this.namespace);
    if (lease) md.set('containerd-lease', lease);
    const timeout = opts.timeoutMs ?? this.timeoutMs;
    const options: grpc.CallOptions = timeout == null ? {} : { deadline: Date.now() + timeout };
    return { method, md, options };
  }

  unary<K extends Method<'unary'>>(key: K, request: Request<K>, opts: CallOptions = {}): Promise<Response<K>> {
    const { method: m, md, options } = this.settings(key, opts);
    return new Promise((resolve, reject) => {
      const call = this.connection.makeUnaryRequest(
        m.path,
        m.requestSerialize,
        m.responseDeserialize,
        request,
        md,
        options,
        (error, value) => {
          if (!error) return resolve(value as Response<K>);
          preserveReason(error, opts.signal);
          reject(error);
        },
      );
      cancelOnAbort(call, opts.signal);
    });
  }

  stream<K extends Method<'stream'>>(
    key: K,
    request: Request<K>,
    opts: CallOptions = {},
  ): ResponseStream<Response<K>> {
    const { method: m, md, options } = this.settings(key, opts);
    const call = this.connection.makeServerStreamRequest(
      m.path,
      m.requestSerialize,
      m.responseDeserialize,
      request,
      md,
      options,
    );
    cancelOnAbort(call, opts.signal);
    return call as ResponseStream<Response<K>>;
  }

  duplex<K extends Method<'duplex'>>(key: K, opts: CallOptions = {}): DuplexStream<Request<K>, Response<K>> {
    const { method: m, md, options } = this.settings(key, opts);
    const call = this.connection.makeBidiStreamRequest(
      m.path,
      m.requestSerialize,
      m.responseDeserialize,
      md,
      options,
    );
    cancelOnAbort(call, opts.signal);
    return call as DuplexStream<Request<K>, Response<K>>;
  }

  version(opts?: CallOptions) {
    return this.unary('Version.Version', {}, opts);
  }
  async listContainers(filters: string[] = [], opts?: CallOptions) {
    return (await this.unary('Containers.List', { filters }, opts)).containers;
  }
  async listImages(filters: string[] = [], opts?: CallOptions) {
    return (await this.unary('Images.List', { filters }, opts)).images;
  }
  async *readBlob(
    digest: string,
    opts: CallOptions & { offset?: number; size?: number } = {},
  ): AsyncGenerator<Buffer> {
    const call = this.stream(
      'Content.Read',
      { digest, offset: String(opts.offset ?? 0), size: String(opts.size ?? 0) },
      opts,
    );
    try {
      for await (const part of call) yield part.data;
    } finally {
      call.cancel();
    }
  }

  /** Send each chunk after its predecessor is acknowledged, including the final commit. */
  async writeBlob(
    source: Uint8Array | AsyncIterable<Uint8Array>,
    opts: CallOptions & {
      ref?: string;
      expected?: string;
      total?: number;
      labels?: Record<string, string>;
    } = {},
  ): Promise<ContentWriteContentResponse> {
    const ref = opts.ref ?? randomUUID();
    const stream = this.duplex('Content.Write', opts);
    // A source can fail or block before the first read of the reply iterator.
    const failed = new Promise<never>((_, reject) => stream.once('error', reject));
    const replies = stream[Symbol.asyncIterator]();
    let offset = 0;
    const send = async (action: 'WRITE' | 'COMMIT', data?: Uint8Array) => {
      stream.write({
        action,
        ref,
        offset: String(offset),
        data,
        expected: opts.expected,
        total: String(opts.total ?? 0),
        labels: opts.labels,
      });
      const result = await replies.next();
      if (result.done) throw new Error('Content stream closed before acknowledgement');
      const reply: ContentWriteContentResponse = result.value;
      offset += data?.byteLength ?? 0;
      if (reply.action !== action || Number(reply.offset) !== offset)
        throw new Error('Invalid content acknowledgement');
      return reply;
    };
    const upload = async () => {
      for await (const part of source instanceof Uint8Array ? [source] : source) {
        if (stream.destroyed || stream.errored) throw stream.errored ?? new Error('Upload closed');
        for (let i = 0; i < part.length; i += 512 * 1024) await send('WRITE', part.subarray(i, i + 512 * 1024));
      }
      const result = await send('COMMIT');
      stream.end();
      while (!(await replies.next()).done) {
        /* Upstream sends the final status again. */
      }
      return result;
    };
    try {
      return await Promise.race([upload(), failed]);
    } finally {
      stream.cancel();
    }
  }

  async withLease<T>(use: (opts: CallOptions) => Promise<T>, labels: Record<string, string> = {}): Promise<T> {
    const { lease } = await this.unary('Leases.Create', { id: randomUUID(), labels });
    try {
      return await use({ lease: lease!.id });
    } finally {
      try {
        await this.unary('Leases.Delete', { id: lease!.id }, { lease: '' });
      } catch (error) {
        // Collection may already have released a time-limited lease.
        if (!(error instanceof Error && 'code' in error && error.code === grpc.status.NOT_FOUND)) throw error;
      }
    }
  }
}
export { importImages, exportImages, unpackImage, type ImportOptions, type ImageDescriptor } from './images/images.js';
export { runContainer, runImage, type RunOptions, type RunImageOptions } from './run.js';
export { pullImage, pushImage, type RegistryOptions } from './images/registry.js';
