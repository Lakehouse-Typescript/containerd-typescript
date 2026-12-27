import { execFile } from 'node:child_process';
import { mkdir, rm, lstat, readdir, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { status } from '@grpc/grpc-js';
import { check, now, Serial, update, validateLabels, type Context, type Handlers } from './common.js';
import { filter } from './filters.js';
import type { Store, Tables } from './store.js';
import type { Events } from './events.js';
import type { Mount, SnapshotsPrepareSnapshotRequest } from './api.js';

const exec = promisify(execFile);
const resource = 'snapshots/native';

export async function copyTree(source: string, target: string) {
  // Preserve hard links, ownership, timestamps, xattrs and symlinks in one pass.
  await exec('cp', ['-a', '--reflink=auto', '--', source + '/.', target]);
}
async function usage(dir: string) {
  let size = 0,
    count = 0;
  const seen = new Set<bigint>();
  async function visit(path: string) {
    const info = await lstat(path, { bigint: true });
    if (seen.has(info.ino)) return;
    seen.add(info.ino);
    size += Number(info.blocks) * 512;
    count++;
    if (info.isDirectory()) for (const entry of await readdir(path)) await visit(join(path, entry));
  }
  await visit(dir);
  return { size: String(size), inodes: String(count) };
}
function native({ snapshotter }: { snapshotter: string }) {
  check(snapshotter === 'native', 'Snapshotter ' + snapshotter + ' not found', status.NOT_FOUND);
}
function mounts(item: Tables['snapshot']) {
  check(item.kind !== 'COMMITTED', 'Mount an active snapshot or a view', status.FAILED_PRECONDITION);
  return {
    mounts: [
      { type: 'bind', source: item.dir, target: '', options: ['rbind', item.kind === 'VIEW' ? 'ro' : 'rw'] },
    ],
  };
}
export class Snapshots {
  readonly serial = new Serial();
  readonly dir: string;
  constructor(
    private readonly db: Store,
    private readonly events: Events,
  ) {
    this.dir = join(db.root, 'snapshots');
  }
  private ensureDetached(ns: string, key: string) {
    check(
      !this.db
        .list(ns, 'container')
        .some(c => c.snapshotter === 'native' && c.snapshotKey === key && this.db.find(ns, 'task', c.id)),
      'Snapshot belongs to a task',
      status.FAILED_PRECONDITION,
    );
    check(
      !this.db.list(ns, 'mount').some(m => m.snapshot === key),
      'Deactivate the snapshot mount first',
      status.FAILED_PRECONDITION,
    );
  }
  resolve(ns: string, input: Mount[], writable: boolean) {
    const mount = input[0];
    check(
      input.length === 1 && mount?.type === 'bind' && !mount.target,
      'Expected a single native snapshot mount',
    );
    const item = this.db
      .list(ns, 'snapshot')
      .find(s => s.dir === mount.source && (!writable || s.kind === 'ACTIVE'));
    check(
      item && (!writable || !mount.options.includes('ro')),
      'Mount must belong to a suitable snapshot in this namespace',
      status.PERMISSION_DENIED,
    );
    if (writable) this.ensureDetached(ns, item.name);
    return item.dir;
  }
  private async prepare(req: SnapshotsPrepareSnapshotRequest, ctx: Context, view: boolean) {
    native(req);
    const { ns } = ctx;
    const { key, parent, labels } = req;
    validateLabels(labels);
    this.db.available(ns, 'snapshot', key);
    const base = parent ? this.db.get(ns, 'snapshot', parent) : undefined;
    check(!base || base.kind === 'COMMITTED', 'Parent must be committed', status.FAILED_PRECONDITION);
    const shared = view && base;
    const dir = shared ? base.dir : join(this.dir, this.db.nextId());
    try {
      if (!shared) {
        await mkdir(dir, { mode: 0o755 });
        if (base) await copyTree(base.dir, dir);
      }
      ctx.signal.throwIfAborted();
      const time = now();
      const record: Tables['snapshot'] = {
        dir,
        name: key,
        parent,
        kind: view ? 'VIEW' : 'ACTIVE',
        labels,
        createdAt: time,
        updatedAt: time,
      };
      this.db.transaction(() => {
        this.db.track(ctx, resource, key);
        this.db.put(ns, 'snapshot', key, record);
      });
      if (!view) this.events.publish(ns, '/snapshot/prepare', 'SnapshotPrepare', req);
      return mounts(record);
    } catch (err) {
      if (!shared) await rm(dir, { recursive: true, force: true });
      throw err;
    }
  }
  async cleanup() {
    await mkdir(this.dir, { recursive: true, mode: 0o700 });
    const active = new Set(this.db.all('snapshot').map(s => s.dir));
    for (const id of await readdir(this.dir)) {
      const path = join(this.dir, id);
      if (/^\d+\.previous$/.test(id)) {
        const target = path.slice(0, -'.previous'.length);
        if (
          active.has(target) &&
          !(await lstat(target).catch(error => {
            if (error.code !== 'ENOENT') throw error;
          }))
        )
          await rename(path, target);
        else await rm(path, { recursive: true, force: true });
      } else if (/^\.apply-[\w-]{6}$/.test(id) || (/^\d+$/.test(id) && !active.has(path))) {
        await rm(path, { recursive: true, force: true });
      }
    }
  }
  handlers(): Handlers {
    const { db, serial, events } = this;
    return {
      'Snapshots.Prepare': (req, ctx) => serial.run(() => this.prepare(req, ctx, false)),
      'Snapshots.View': (req, ctx) => serial.run(() => this.prepare(req, ctx, true)),
      'Snapshots.Stat': (req, { ns }) => {
        native(req);
        return { info: db.get(ns, 'snapshot', req.key) };
      },
      'Snapshots.Mounts': (req, { ns }) => {
        native(req);
        return mounts(db.get(ns, 'snapshot', req.key));
      },
      'Snapshots.Commit': (req, ctx) =>
        serial.run(async () => {
          native(req);
          const { ns } = ctx;
          const { key, name, labels } = req;
          const active = db.get(ns, 'snapshot', key);
          this.ensureDetached(ns, key);
          check(active.kind === 'ACTIVE', 'Only active snapshots can be committed', status.FAILED_PRECONDITION);
          check(!req.parent || req.parent === active.parent, 'Parent mismatch', status.FAILED_PRECONDITION);
          validateLabels(labels);
          db.available(ns, 'snapshot', name);
          const time = now();
          db.transaction(() => {
            db.remove(ns, 'snapshot', key);
            db.forget(ns, resource, key);
            db.track(ctx, resource, name);
            db.put(ns, 'snapshot', name, {
              ...active,
              name,
              labels,
              kind: 'COMMITTED',
              createdAt: time,
              updatedAt: time,
            });
          });
          events.publish(ns, '/snapshot/commit', 'SnapshotCommit', req);
          return {};
        }),
      'Snapshots.Remove': (req, { ns }) =>
        serial.run(async () => {
          native(req);
          const { key } = req;
          const record = db.get(ns, 'snapshot', key);
          this.ensureDetached(ns, key);
          check(
            !db.list(ns, 'snapshot').some(s => s.parent === key),
            'Snapshot has children',
            status.FAILED_PRECONDITION,
          );
          db.transaction(() => {
            db.remove(ns, 'snapshot', key);
            db.forget(ns, resource, key);
          });
          if (!(record.kind === 'VIEW' && record.parent)) await rm(record.dir, { recursive: true, force: true });
          events.publish(ns, '/snapshot/remove', 'SnapshotRemove', req);
          return {};
        }),
      'Snapshots.Update': (req, { ns }) => {
        native(req);
        check(req.info, 'Snapshot info required');
        const old = db.get(ns, 'snapshot', req.info.name);
        const info = update(old, { ...req.info, dir: old.dir }, req.updateMask?.paths);
        info.updatedAt = now();
        db.put(ns, 'snapshot', info.name, info);
        return { info };
      },
      'Snapshots.Usage': (req, { ns }) =>
        serial.run(async () => {
          native(req);
          const s = db.get(ns, 'snapshot', req.key);
          return s.kind === 'VIEW' && s.parent ? { size: '0', inodes: '0' } : usage(s.dir);
        }),
      async *'Snapshots.List'(req, { ns }) {
        native(req);
        const items = db.list(ns, 'snapshot').filter(filter(req.filters));
        for (let i = 0; i < items.length; i += 100) yield { info: items.slice(i, i + 100) };
      },
      'Snapshots.Cleanup': req =>
        serial.run(async () => {
          native(req);
          await this.cleanup();
          return {};
        }),
    };
  }
}
