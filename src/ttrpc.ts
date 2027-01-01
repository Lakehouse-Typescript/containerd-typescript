import { createConnection, createServer, type Socket } from 'node:net';
import { once } from 'node:events';
import { chmod } from 'node:fs/promises';
import { status } from '@grpc/grpc-js';
import { encode, decode, schema } from './schema.js';
import { check, RpcError } from './common.js';
import { socketPath } from './protocol.js';
import type { Events } from './events.js';

const maxFrame = 4 * 1024 * 1024;
function frame(id: number, type: number, message: Buffer) {
  check(message.length <= maxFrame, 'Oversized ttrpc frame', status.RESOURCE_EXHAUSTED);
  const header = Buffer.alloc(10);
  header.writeUInt32BE(message.length);
  header.writeUInt32BE(id, 4);
  header[8] = type;
  return Buffer.concat([header, message]);
}
export async function* frames(socket: AsyncIterable<Buffer>) {
  const header = Buffer.allocUnsafe(10);
  let filled = 0;
  let remaining = 0;
  let partial: Buffer | undefined;
  for await (const piece of socket) {
    let offset = 0;
    while (offset < piece.length) {
      if (filled < header.length) {
        const count = piece.copy(header, filled, offset);
        filled += count;
        offset += count;
        if (filled < header.length) break;
        remaining = header.readUInt32BE();
        check(remaining <= maxFrame, 'Oversized ttrpc frame', status.RESOURCE_EXHAUSTED);
      }
      // Share a contiguous payload. A fragmented frame needs just one bounded
      // allocation, even when the stream delivers a byte at a time.
      let data: Buffer;
      if (partial || piece.length - offset < remaining) {
        if (offset === piece.length) break;
        partial ??= Buffer.allocUnsafe(remaining);
        const copied = piece.copy(partial, partial.length - remaining, offset);
        offset += copied;
        remaining -= copied;
        if (remaining > 0) break;
        data = partial;
        partial = undefined;
      } else {
        data = piece.subarray(offset, offset + remaining);
        offset += remaining;
      }
      filled = 0;
      yield { id: header.readUInt32BE(4), type: header[8], data };
    }
  }
}

const taskService = schema.lookupService('containerd.task.v3.Task');
export async function callShim(address: string, ns: string, method: string, data: object, signal?: AbortSignal) {
  const rpc = taskService.methods[method]!;
  const payload = encode(rpc.resolvedRequestType!, data);
  const request = frame(
    1,
    1,
    encode('ttrpc.Request', {
      service: 'containerd.task.v3.Task',
      method,
      payload,
      metadata: [{ key: 'containerd-namespace', value: ns }],
    }),
  );
  const socket = createConnection({ path: socketPath(address), signal });
  if (method !== 'Wait')
    socket.setTimeout(30_000, () => socket.destroy(new RpcError(status.DEADLINE_EXCEEDED, 'Shim timeout')));
  try {
    socket.write(request);
    for await (const response of frames(socket)) {
      check(response.id === 1 && response.type === 2, 'Invalid shim response', status.DATA_LOSS);
      const reply = decode('ttrpc.Response', response.data);
      if (reply.status?.code) throw new RpcError(reply.status.code, reply.status.message);
      return decode(rpc.resolvedResponseType!, reply.payload);
    }
    throw new RpcError(status.UNAVAILABLE, 'Shim closed the connection');
  } catch (error) {
    if (error instanceof RpcError) throw error;
    throw new RpcError(signal?.aborted ? status.CANCELLED : status.UNAVAILABLE, (error as Error).message);
  } finally {
    socket.destroy();
  }
}

export async function listenForEvents(path: string, events: Events) {
  const sockets = new Set<Socket>();
  const server = createServer(socket => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    async function serve() {
      for await (const message of frames(socket)) {
        let result = { code: 0, message: '' };
        try {
          const req = decode('ttrpc.Request', message.data);
          check(
            message.type === 1 &&
              req.service === 'containerd.services.events.ttrpc.v1.Events' &&
              req.method === 'Forward',
            'Expected Events.Forward',
            status.UNIMPLEMENTED,
          );
          const { envelope } = decode('containerd.services.events.ttrpc.v1.ForwardRequest', req.payload);
          events.forward(envelope);
        } catch (error) {
          result = {
            code: error instanceof RpcError ? error.code : status.INVALID_ARGUMENT,
            message: (error as Error).message,
          };
        }
        if (!socket.write(frame(message.id, 2, encode('ttrpc.Response', { status: result }))))
          await once(socket, 'drain');
      }
    }
    void serve().catch(() => socket.destroy());
  });
  server.listen(socketPath(path));
  await once(server, 'listening');
  try {
    await chmod(path, 0o600);
  } catch (err) {
    server.close();
    throw err;
  }
  return () => {
    for (const socket of sockets) socket.destroy();
    server.close();
  };
}
