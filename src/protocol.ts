import * as grpc from '@grpc/grpc-js';
import type { Any, RPC } from './api.js';
import { decode, encode, schema, services } from './schema.js';

export type Input<T> = T extends Buffer
  ? Uint8Array
  : T extends (infer U)[]
    ? readonly Input<U>[]
    : T extends object
      ? { [P in keyof T]?: Input<T[P]> }
      : T;
export type Method<Mode extends string> = { [K in keyof RPC]: RPC[K][2] extends Mode ? K : never }[keyof RPC];
export type Request<K extends keyof RPC> = Input<RPC[K][0]>;
export type Response<K extends keyof RPC> = RPC[K][1];

export const definitions: Record<string, grpc.ServiceDefinition> = {};
export const methods = new Map<string, grpc.MethodDefinition<object, object>>();
for (const [service, s] of services) {
  const definition: Record<string, grpc.MethodDefinition<object, object>> = {};
  for (const m of s.methodsArray) {
    const req = m.resolvedRequestType!;
    const res = m.resolvedResponseType!;
    const method: grpc.MethodDefinition<object, object> = {
      path: '/' + s.fullName.slice(1) + '/' + m.name,
      requestStream: !!m.requestStream,
      responseStream: !!m.responseStream,
      requestSerialize: data => encode(req, data),
      requestDeserialize: data => decode(req, data),
      responseSerialize: data => encode(res, data),
      responseDeserialize: data => decode(res, data),
    };
    definition[m.name] = method;
    methods.set(service + '.' + m.name, method);
  }
  definitions[service] = definition;
}

export function pack(type: string, data: object): Any {
  return { type_url: type, value: encode(type, data) };
}
export function unpack(data: Any): Record<string, unknown> {
  const type = data.type_url.split('/').at(-1)!;
  if (schema.lookup(type)) return decode(type, data.value);
  if (data.type_url.startsWith('types.containerd.io/opencontainers/')) return JSON.parse(data.value.toString());
  throw new Error('Unknown message type ' + data.type_url);
}
export function ociSpec(spec: object, kind: 'Spec' | 'Process' | 'LinuxResources' = 'Spec'): Any {
  return {
    type_url: 'types.containerd.io/opencontainers/runtime-spec/1/' + kind,
    value: Buffer.from(JSON.stringify(spec)),
  };
}
export function socketPath(address: string) {
  const path = address.replace(/^unix:(?:\/\/)?/, '');
  if (!path.startsWith('/') || path.includes('\0') || Buffer.byteLength(path) > 107) {
    throw new Error('Use an absolute Unix socket path up to 107 bytes');
  }
  return path;
}
