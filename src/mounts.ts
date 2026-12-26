import { execFile } from 'node:child_process';
import { mkdir, rmdir, stat } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { promisify } from 'node:util';
import { status } from '@grpc/grpc-js';
import { check, now, update, validateLabels, type Handlers } from './common.js';
import { filter } from './filters.js';
import type { Store, Tables } from './store.js';
import type { Snapshots } from './snapshots.js';

const exec = promisify(execFile);
type Activation = Tables['mount'];

// Distinguish an existing bind from an empty target left behind by a reboot.
async function attached(record: Activation) {
  const target = await stat(record.point, { bigint: true }).catch(error => {
    if (error.code !== 'ENOENT') throw error;
  });
  if (!target) return false;
  const source = await stat(record.source, { bigint: true });
  return target.dev === source.dev && target.ino === source.ino;
}

export class Mounts {
  private readonly root: string;
  constructor(
    private readonly db: Store,
    private readonly snapshots: Snapshots,
    state: string,
  ) {
    this.root = join(state, 'mounts');
  }

  async recover() {
    for (const record of this.db.all('mount')) {
      check(
        dirname(record.point) === this.root,
        'Resume with the original mount state directory',
        status.FAILED_PRECONDITION,
      );
      if (!record.info || !(await attached(record))) await this.deactivate(record);
    }
  }

  // Call under the snapshot lock, including when collecting expired leases.
  async deactivate(record: Activation) {
    if (await attached(record)) await exec('umount', ['-n', '-i', '--', record.point]);
    // A live or replaced target must never be traversed during cleanup.
    await rmdir(record.point).catch(error => {
      if (error.code !== 'ENOENT') throw error;
    });
    this.db.remove(record.ns, 'mount', record.name);
  }

  handlers(): Handlers {
    const { db, snapshots } = this;
    const existing = (ns: string, name: string) => {
      const record = db.get(ns, 'mount', name);
      check(record.info, 'Activation in progress', status.UNAVAILABLE);
      return record.info;
    };
    return {
      'Mounts.Activate': ({ name, temporary, mounts, labels }, ctx) =>
        snapshots.serial.run(async () => {
          const { ns, lease, signal } = ctx;
          check(temporary, 'Perform ordinary system mounts in the caller', status.UNIMPLEMENTED);
          validateLabels(labels);
          db.available(ns, 'mount', name);
          const mount = mounts[0];
          check(
            mount && mounts.length === 1 && mount.type === 'bind' && !mount.target,
            'Supply a single native snapshot bind mount',
            status.UNIMPLEMENTED,
          );
          check(
            mount.options.every(o => ['bind', 'rbind', 'ro', 'rw', 'nosuid', 'nodev', 'noexec'].includes(o)) &&
              !(mount.options.includes('ro') && mount.options.includes('rw')),
            'Invalid bind mount options',
          );
          const readonly = mount.options.includes('ro');
          const source = mount.source;
          const snapshot = db
            .list(ns, 'snapshot')
            .find(s => s.dir === source && (s.kind === 'ACTIVE' || (readonly && s.kind === 'VIEW')));
          check(
            snapshot,
            'Use a native active snapshot or read-only view in this namespace',
            status.PERMISSION_DENIED,
          );
          const point = join(this.root, db.nextId());
          const record: Activation = { name, ns, source, point, lease, snapshot: snapshot.name };
          await mkdir(this.root, { recursive: true, mode: 0o700 });
          await mkdir(point, { mode: 0o700 });
          // Save intent before the first mount so startup can undo a partial activation.
          try {
            db.put(ns, 'mount', name, record);
          } catch (error) {
            await rmdir(point);
            throw error;
          }
          try {
            await exec('mount', ['-n', '-i', '--bind', '--', source, point]);
            const flags = ['remount', 'bind', 'nosuid', 'nodev', readonly ? 'ro' : 'rw'];
            if (mount.options.includes('noexec')) flags.push('noexec');
            await exec('mount', ['-n', '-i', '-o', flags.join(','), '--', source, point]);
            signal.throwIfAborted();
            if (lease) db.get(ns, 'lease', lease);
            const info = {
              name,
              labels,
              active: [{ mount, mountPoint: point, mountedAt: now(), data: {} }],
              system: [{ type: 'bind', source: point, target: '', options: ['rbind'] }],
            };
            db.put(ns, 'mount', name, { ...record, info });
            return { info };
          } catch (error) {
            await this.deactivate(record);
            throw error;
          }
        }),
      'Mounts.Info': ({ name }, { ns }) => ({ info: existing(ns, name) }),
      'Mounts.Update': ({ info: patch, updateMask }, { ns }) =>
        snapshots.serial.run(async () => {
          check(patch, 'Activation info required');
          const info = update(existing(ns, patch.name), patch, updateMask?.paths);
          db.put(ns, 'mount', patch.name, { ...db.get(ns, 'mount', patch.name), info });
          return { info };
        }),
      async *'Mounts.List'({ filters }, { ns }) {
        const matches = filter(filters);
        for (const { info } of db.list(ns, 'mount')) if (info && matches(info)) yield { info };
      },
      'Mounts.Deactivate': ({ name }, { ns }) =>
        snapshots.serial.run(async () => {
          await this.deactivate(db.get(ns, 'mount', name));
          return {};
        }),
    };
  }
}
