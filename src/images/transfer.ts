import { Metadata, status, type ServiceError } from '@grpc/grpc-js';
import type { Any } from '../api.js';
import { ContainerdClient, exportImages, importImages, pullImage, pushImage } from '../client.js';
import { pack } from '../protocol.js';
import { decode } from '../schema.js';
import { check, RpcError, type Handlers } from '../common.js';

const transfer = 'containerd.types.transfer.';
function message(data: Any | null, type: string) {
  check(data?.type_url.split('/').at(-1) === type, 'Expected ' + type, status.UNIMPLEMENTED);
  try {
    return decode(type, data.value);
  } catch {
    throw new RpcError(status.INVALID_ARGUMENT, 'Invalid ' + type);
  }
}

// One message can be outstanding. The sender continues after gRPC has drained it.
class Channel {
  private pending?: { item: Any; resolve: () => void; reject: (error: Error) => void };
  private wake?: () => void;
  private cancelRead?: (error: Error) => void;
  private closed = false;
  claimed = false;
  constructor(private readonly source: AsyncIterator<Any>) {}
  send(item: Any) {
    check(!this.closed && !this.pending, 'Stream closed or busy', status.CANCELLED);
    return new Promise<void>((resolve, reject) => {
      this.pending = { item, resolve, reject };
      this.wake?.();
    });
  }
  close() {
    this.closed = true;
    const error = new RpcError(status.CANCELLED, 'Stream closed');
    this.pending?.reject(error);
    this.cancelRead?.(error);
    this.wake?.();
  }
  // The transfer RPC may end while its separate data stream is still open.
  private async receive() {
    check(!this.closed, 'Stream closed', status.CANCELLED);
    try {
      return await new Promise<IteratorResult<Any>>((resolve, reject) => {
        this.cancelRead = reject;
        this.source.next().then(resolve, reject);
      });
    } finally {
      this.cancelRead = undefined;
    }
  }
  async *outgoing() {
    while (!this.closed) {
      const pending = this.pending;
      if (pending) {
        yield pending.item;
        this.pending = undefined;
        pending.resolve();
      } else
        await new Promise<void>(resolve => {
          this.wake = resolve;
        });
    }
  }
  async *read() {
    let remaining = 0;
    while (!this.closed) {
      if (remaining < 64 * 1024) {
        await this.send(pack(transfer + 'WindowUpdate', { update: 65536 }));
        remaining += 65536;
      }
      const chunk = await this.receive();
      if (chunk.done) return;
      const bytes = message(chunk.value, transfer + 'Data').data as Buffer;
      check(bytes.length <= remaining, 'Transfer exceeded receive window');
      remaining -= bytes.length;
      yield bytes;
    }
  }
  async write(source: AsyncIterable<Buffer>) {
    let remaining = 0;
    for await (const chunk of source) {
      for (let offset = 0; offset < chunk.length;) {
        if (!remaining) {
          const update = await this.receive();
          check(!update.done, 'Receiver closed early', status.CANCELLED);
          remaining = message(update.value, transfer + 'WindowUpdate').update;
          check(remaining > 0, 'Invalid transfer window');
        }
        const data = chunk.subarray(offset, offset + Math.min(32768, remaining));
        await this.send(pack(transfer + 'Data', { data }));
        remaining -= data.length;
        offset += data.length;
      }
    }
  }
}

export function transfers(address: string): Handlers {
  const registry = new Map<string, Channel>();
  return {
    async *'Streaming.Stream'(requests, { ns, signal }) {
      const source = requests[Symbol.asyncIterator]();
      const first = await source.next();
      check(!first.done, 'Missing stream registration');
      const { id } = message(first.value, 'containerd.services.streaming.v1.StreamInit');
      const key = ns + '/' + id;
      check(id, 'Stream name required');
      check(!registry.has(key), 'Stream name already registered', status.ALREADY_EXISTS);
      const channel = new Channel(source);
      registry.set(key, channel);
      const close = () => channel.close();
      signal.addEventListener('abort', close);
      try {
        yield pack('google.protobuf.Empty', {});
        yield* channel.outgoing();
      } finally {
        signal.removeEventListener('abort', close);
        channel.close();
        registry.delete(key);
      }
    },
    async 'Transfer.Transfer'({ source, destination, options }, { ns, lease, signal }) {
      const channels: Channel[] = [];
      function claim(id: string) {
        const channel = registry.get(ns + '/' + id);
        check(channel && !channel.claimed, 'Transfer stream unavailable', status.NOT_FOUND);
        channel.claimed = true;
        channels.push(channel);
        return channel;
      }
      const client = new ContainerdClient({ address, namespace: ns, lease });
      const stop = () => channels.forEach(channel => channel.close());
      signal.addEventListener('abort', stop);
      try {
        const progress = options?.progressStream ? claim(options.progressStream) : undefined;
        const pull = source?.type_url.endsWith('.OCIRegistry');
        if (pull || destination?.type_url.endsWith('.OCIRegistry')) {
          const remote = message(pull ? source : destination, transfer + 'OCIRegistry');
          const store = message(pull ? destination : source, transfer + 'ImageStore');
          const resolver = remote.resolver;
          if (resolver?.authStream) claim(resolver.authStream);
          if (resolver?.logsStream) claim(resolver.logsStream);
          const unpack = store.unpacks[0];
          const opts = {
            signal,
            lease,
            plainHTTP: resolver?.defaultScheme === 'http',
            name: store.name,
            labels: store.labels,
            unpack: !!unpack,
            platform: store.platforms[0],
            snapshotter: unpack?.snapshotter || 'native',
          };
          if (pull) await pullImage(client, remote.reference, opts);
          else await pushImage(client, remote.reference, opts);
          await progress?.send(
            pack(transfer + 'Progress', { event: pull ? 'saved' : 'pushed', name: remote.reference }),
          );
        } else if (source?.type_url.endsWith('.ImageImportStream')) {
          const input = message(source, transfer + 'ImageImportStream');
          const reader = claim(input.stream);
          const store = message(destination, transfer + 'ImageStore');
          const ref = store.extraReferences.find((r: { isPrefix: boolean }) => r.isPrefix);
          const unpack = store.unpacks[0];
          check(!input.forceCompress, 'Use precompressed OCI blobs', status.UNIMPLEMENTED);
          const names = await importImages(client, reader.read(), {
            signal,
            prefix: ref?.name,
            indexName: store.name,
            digests: ref?.addDigest,
            skipNamedDigest: ref?.skipNamedDigest,
            labels: store.labels,
            unpack: !!unpack,
            snapshotter: unpack?.snapshotter || 'native',
            platform: unpack?.platform,
          });
          for (const name of names) await progress?.send(pack(transfer + 'Progress', { event: 'saved', name }));
        } else if (destination?.type_url.endsWith('.ImageExportStream')) {
          const output = message(destination, transfer + 'ImageExportStream');
          const writer = claim(output.stream);
          const store = message(source, transfer + 'ImageStore');
          const names = [store.name, ...store.extraReferences.map((r: { name: string }) => r.name)].filter(
            Boolean,
          );
          await writer.write(exportImages(client, names, { signal }));
        } else throw new RpcError(status.UNIMPLEMENTED, 'Use OCI image archives or local registry transfer');
        return {};
      } catch (error) {
        if (error instanceof Error && 'metadata' in error && error.metadata instanceof Metadata) {
          const { code, details } = error as ServiceError;
          throw new RpcError(code, details);
        }
        throw error;
      } finally {
        signal.removeEventListener('abort', stop);
        stop();
        client.close();
      }
    },
  };
}
