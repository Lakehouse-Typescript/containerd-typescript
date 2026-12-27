import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, existsSync, linkSync, mkdirSync, readdirSync, rmSync, statSync } from 'node:fs';
import { open, type FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import { status } from '@grpc/grpc-js';
import type { ContentInfo, ContentWriteContentRequest } from './api.js';
import type { Store, Tables } from './store.js';
import type { Events } from './events.js';
import { check, digest, now, update, validateLabels, type Context, type Handlers } from './common.js';
import { filter } from './filters.js';

type Ingest = Tables['ingest'];
const chunk = 256 * 1024;
function integer(input: string): number {
  const value = Number(input);
  check(Number.isSafeInteger(value), 'Offset or size is outside the supported range', status.OUT_OF_RANGE);
  return value;
}

export class Content {
  private readonly writers = new Set<string>();
  private readonly dir: string;
  constructor(
    private readonly db: Store,
    private readonly events: Events,
  ) {
    this.dir = join(db.root, 'content');
    mkdirSync(join(this.dir, 'ingest'), { recursive: true, mode: 0o700 });
    mkdirSync(join(this.dir, 'blobs'), { recursive: true, mode: 0o700 });
  }
  recover() {
    const ingests = new Set<string>();
    for (const { name: ns } of this.db.list('', 'namespace')) {
      for (const item of this.db.list(ns, 'ingest')) {
        const file = statSync(item.file, { throwIfNoEntry: false });
        if (!file) {
          this.db.transaction(() => this.forget(ns, item.ref));
          continue;
        }
        ingests.add(item.file);
        // A crash can separate a write or truncate from its SQLite update.
        const offset = String(file.size);
        if (offset !== item.offset) this.db.put(ns, 'ingest', item.ref, { ...item, offset });
      }
    }
    for (const name of readdirSync(join(this.dir, 'ingest'))) {
      const path = join(this.dir, 'ingest', name);
      if (/^[a-f0-9-]{36}$/.test(name) && !ingests.has(path)) rmSync(path, { force: true });
    }
    for (const name of readdirSync(join(this.dir, 'blobs'))) {
      if (/^sha(256|384|512):[a-f0-9]+$/.test(name) && !this.db.hasId('content', name)) {
        rmSync(this.path(name), { force: true });
      }
    }
  }
  path(id: string) {
    return join(this.dir, 'blobs', digest(id));
  }
  private key(ns: string, ref: string) {
    return ns + '\0' + ref;
  }

  private forget(ns: string, ref: string) {
    this.db.remove(ns, 'ingest', ref);
    this.db.forget(ns, 'ingests', ref);
  }
  private abort(ns: string, ref: string) {
    const { file } = this.db.get(ns, 'ingest', ref);
    this.db.transaction(() => this.forget(ns, ref));
    rmSync(file, { force: true });
  }

  commit(ctx: Context, file: string, id: string, labels: Record<string, string>, ref?: string) {
    const { ns } = ctx;
    validateLabels(labels);
    const time = now();
    const info: ContentInfo = {
      digest: id,
      createdAt: time,
      updatedAt: time,
      size: String(statSync(file).size),
      labels,
    };
    const path = this.path(id);
    const existing = this.db.find(ns, 'content', id);
    let linked = false;
    try {
      this.db.transaction(() => {
        this.db.track(ctx, 'content', id);
        if (ref) this.forget(ns, ref);
        if (!existing) this.db.put(ns, 'content', id, info);
        if (!existsSync(path)) {
          linkSync(file, path);
          linked = true;
        }
      });
    } catch (error) {
      // A retry can truncate the ingest. Undo only the link made by this commit.
      if (linked) rmSync(path, { force: true });
      throw error;
    }
    rmSync(file, { force: true });
    if (!existing) this.events.publish(ns, '/content/create', 'ContentCreate', info);
    return existing ?? info;
  }

  private async *write(requests: AsyncIterable<ContentWriteContentRequest>, ctx: Context) {
    const { ns } = ctx;
    let current: Ingest | undefined;
    let handle: FileHandle | undefined;
    let lock: string | undefined;
    let hash = createHash('sha256');
    let algorithm = 'sha256';
    try {
      for await (const req of requests) {
        if (!current) {
          check(req.ref && !req.ref.includes('\0'), 'First write requires a reference');
          const key = this.key(ns, req.ref);
          check(!this.writers.has(key), 'Writer is already active', status.UNAVAILABLE);
          this.writers.add(key);
          lock = key;
          current = this.db.find(ns, 'ingest', req.ref);
        }
        check(!req.ref || !current || req.ref === current.ref, 'Reference changed during write');
        const expected = req.expected || current?.expected || '';
        const total = Math.max(0, integer(req.total)) || Number(current?.total ?? 0);
        if (expected) {
          digest(expected);
          if (this.db.find(ns, 'content', expected)) {
            this.db.track(ctx, 'content', expected);
            if (current) this.abort(ns, current.ref);
            check(false, 'Content ' + expected + ' already exists', status.ALREADY_EXISTS);
          }
        }
        if (!current) {
          const file = join(this.dir, 'ingest', randomUUID());
          const time = now();
          current = {
            file,
            ref: req.ref,
            offset: '0',
            total: String(total),
            expected,
            startedAt: time,
            updatedAt: time,
          };
          handle = await open(file, 'wx+', 0o600);
          const item = current;
          try {
            this.db.transaction(() => {
              this.db.track(ctx, 'ingests', item.ref);
              this.db.put(ns, 'ingest', item.ref, item);
            });
          } catch (err) {
            rmSync(file, { force: true });
            throw err;
          }
        }
        const nextAlgorithm = expected.split(':')[0] || algorithm;
        if (!handle || nextAlgorithm !== algorithm) {
          handle ??= await open(current.file, 'r+');
          algorithm = nextAlgorithm;
          hash = createHash(algorithm);
          for await (const bytes of createReadStream(current.file, { signal: ctx.signal })) hash.update(bytes);
          current.offset = String((await handle.stat()).size);
        }
        current.total = String(total);
        current.expected = expected;
        let offset = integer(current.offset);
        if (req.action !== 'STAT') {
          check(req.action === 'WRITE' || req.action === 'COMMIT', 'Invalid write action');
          const position = integer(req.offset);
          check(position === 0 || position === offset, 'Expected offset ' + offset, status.OUT_OF_RANGE);
          if (position === 0 && offset > 0) {
            await handle.truncate(0);
            offset = 0;
            hash = createHash(algorithm);
          }
          const bytes = req.data;
          for (let written = 0; written < bytes.length;) {
            const { bytesWritten } = await handle.write(bytes, written, bytes.length - written, offset + written);
            check(bytesWritten, 'Unable to advance write', status.DATA_LOSS);
            written += bytesWritten;
          }
          if (bytes.length) hash.update(bytes);
          current.offset = String(offset + bytes.length);
          current.updatedAt = now();
        }
        this.db.put(ns, 'ingest', current.ref, current);
        const id = algorithm + ':' + hash.copy().digest('hex');
        if (req.action === 'COMMIT') {
          check(!total || Number(current.offset) === total, 'Content size mismatch', status.FAILED_PRECONDITION);
          check(!expected || expected === id, 'Content digest mismatch', status.FAILED_PRECONDITION);
          await handle.sync();
          const exists = this.db.find(ns, 'content', id);
          this.commit(ctx, current.file, id, req.labels, current.ref);
          check(!exists, 'Content ' + id + ' already exists', status.ALREADY_EXISTS);
        }
        yield { ...current, action: req.action, digest: id };
        if (req.action === 'COMMIT') return;
      }
      check(current, 'First write requires a reference');
    } finally {
      if (lock) this.writers.delete(lock);
      await handle?.close();
    }
  }

  handlers(): Handlers {
    const { db, events } = this;
    const content = this;
    return {
      'Content.Write': (requests, ctx) => this.write(requests, ctx),
      'Content.Info': ({ digest: id }, { ns }) => ({ info: db.get(ns, 'content', digest(id)) }),
      'Content.Update': ({ info: patch, updateMask }, { ns }) => {
        check(patch, 'Content info required');
        const info = update(db.get(ns, 'content', digest(patch.digest)), patch, updateMask?.paths);
        info.updatedAt = now();
        db.put(ns, 'content', info.digest, info);
        return { info };
      },
      async *'Content.List'({ filters }, { ns }) {
        const records = db.list(ns, 'content').filter(filter(filters));
        for (let i = 0; i < records.length; i += 100) yield { info: records.slice(i, i + 100) };
      },
      async *'Content.Read'({ digest: id, offset, size }, { ns, signal }) {
        const length = Number(db.get(ns, 'content', digest(id)).size);
        const start = Math.max(0, integer(offset));
        check(start <= length, 'Read past end of blob', status.OUT_OF_RANGE);
        const limit = integer(size);
        const end = limit > 0 ? Math.min(length, start + limit) : length;
        if (end === start) return;
        const file = await open(content.path(id), 'r');
        let cursor = 0;
        try {
          for await (const data of file.createReadStream({ start, end: end - 1, highWaterMark: chunk, signal })) {
            yield { offset: String(cursor), data };
            cursor += data.length;
          }
          check(cursor === end - start, 'Unexpected end of blob', status.DATA_LOSS);
        } finally {
          await file.close();
        }
      },
      'Content.Delete': ({ digest: id }, { ns }) => {
        db.transaction(() => {
          db.remove(ns, 'content', digest(id));
          db.forget(ns, 'content', id);
        });
        if (!db.hasId('content', id)) rmSync(this.path(id), { force: true });
        events.publish(ns, '/content/delete', 'ContentDelete', { digest: id });
        return {};
      },
      'Content.Status': ({ ref }, { ns }) => ({ status: db.get(ns, 'ingest', ref) }),
      'Content.ListStatuses': ({ filters }, { ns }) => ({
        statuses: db.list(ns, 'ingest').filter(filter(filters)),
      }),
      'Content.Abort': ({ ref }, { ns }) => {
        check(!this.writers.has(this.key(ns, ref)), 'Writer is active', status.FAILED_PRECONDITION);
        this.abort(ns, ref);
        return {};
      },
    };
  }
}
