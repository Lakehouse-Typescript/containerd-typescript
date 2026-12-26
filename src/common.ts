import { status } from '@grpc/grpc-js';
import type { RPC, Timestamp } from './api.js';
import type { Input, Method } from './protocol.js';

export interface Context {
  ns: string;
  lease: string;
  signal: AbortSignal;
}
type Result<K extends keyof RPC> = Input<RPC[K][1]>;
export type Handlers = {
  [K in Method<'unary'>]?: (request: RPC[K][0], ctx: Context) => Result<K> | Promise<Result<K>>;
} & {
  [K in Method<'stream'>]?: (request: RPC[K][0], ctx: Context) => AsyncIterable<Result<K>>;
} & {
  [K in Method<'duplex'>]?: (requests: AsyncIterable<RPC[K][0]>, ctx: Context) => AsyncIterable<Result<K>>;
};

export class RpcError extends Error {
  constructor(
    readonly code: status,
    message: string,
  ) {
    super(message);
  }
}
export function check(condition: unknown, message: string, code = status.INVALID_ARGUMENT): asserts condition {
  if (!condition) throw new RpcError(code, message);
}
export function identifier(value: string) {
  check(
    value && value.length <= 76 && /^[a-zA-Z0-9]+(?:[_.-][a-zA-Z0-9]+)*$/.test(value),
    'Invalid identifier ' + value,
  );
  return value;
}
export function digest(value: string) {
  check(
    /^(?:sha256:[a-f0-9]{64}|sha384:[a-f0-9]{96}|sha512:[a-f0-9]{128})$/.test(value),
    'Invalid digest ' + value,
  );
  return value;
}
export function now(): Timestamp {
  const ms = Date.now();
  return { seconds: String(Math.floor(ms / 1000)), nanos: (ms % 1000) * 1_000_000 };
}
export function validateLabels(labels: Record<string, string>) {
  for (const [key, value] of Object.entries(labels)) {
    check(
      key && Buffer.byteLength(key) + Buffer.byteLength(value) <= 4096,
      'Label needs a key and at most 4096 bytes',
    );
  }
}
export function update<T extends { labels: Record<string, string> }>(
  old: T,
  patch: T,
  paths: string[] | undefined,
  mutable: (keyof T & string)[] = ['labels'],
): T {
  const next = { ...old };
  for (const path of paths?.length ? paths : mutable) {
    const [name] = path.split('.');
    const key = (name === 'snapshotkey' || name === 'snapshot_key' ? 'snapshotKey' : name) as keyof T & string;
    check(mutable.includes(key), 'Immutable or unknown field ' + path);
    if (!path.includes('.')) next[key] = patch[key];
    else {
      check(key === 'labels' || key === 'extensions', 'Invalid field ' + path);
      const sub = path.slice(key.length + 1);
      check(sub, 'Empty map key');
      const values = { ...next[key] } as Record<string, unknown>;
      const changes = patch[key] as Record<string, unknown>;
      if (!Object.hasOwn(changes, sub) || changes[sub] === '') delete values[sub];
      else Object.defineProperty(values, sub, { value: changes[sub], enumerable: true, configurable: true });
      next[key] = values as T[typeof key];
    }
  }
  validateLabels(next.labels);
  return next;
}

export class Serial {
  private tail = Promise.resolve();
  run<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.tail.then(operation);
    this.tail = result.then(
      () => {},
      () => {},
    );
    return result;
  }
}
