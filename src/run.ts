import { randomUUID } from 'node:crypto';
import { posix } from 'node:path';
import { status } from '@grpc/grpc-js';
import { prepareImage } from './images/images.js';
import { check } from './common.js';
import { ociSpec } from './protocol.js';
import type { ContainerdClient, CallOptions } from './client.js';
import type { Mount } from './api.js';

export interface RunOptions extends CallOptions {
  id: string;
  spec: object;
  image?: string;
  snapshotter?: string;
  snapshotKey?: string;
  rootfs?: Mount[];
  stdout?: string;
  stderr?: string;
  stdin?: string;
  labels?: Record<string, string>;
}

/** Run an OCI bundle to completion and release the task and container on exit. */
export async function runContainer(client: ContainerdClient, opts: RunOptions) {
  const { id, spec, rootfs, stdin, stdout, stderr, labels, namespace, lease, signal, timeoutMs } = opts;
  const cleanup = { namespace, lease: '', timeoutMs: 30_000 };
  // Wait for each creation receipt so cancellation can release owned resources.
  const create = { namespace, lease, timeoutMs };
  const call = { ...create, signal };
  const task = { containerId: id };
  const checkCancellation = () => check(!signal?.aborted, 'Run cancelled', status.CANCELLED);
  checkCancellation();
  await client.unary(
    'Containers.Create',
    {
      container: {
        id,
        labels,
        image: opts.image,
        snapshotter: opts.snapshotter,
        snapshotKey: opts.snapshotKey,
        runtime: { name: 'io.containerd.runc.v2' },
        spec: ociSpec(spec),
      },
    },
    create,
  );
  try {
    checkCancellation();
    await client.unary('Tasks.Create', { ...task, rootfs, stdin, stdout, stderr }, create);
    try {
      checkCancellation();
      await client.unary('Tasks.Start', task, call);
      return await client.unary('Tasks.Wait', task, call);
    } catch (error) {
      await client.unary('Tasks.Kill', { ...task, signal: 9, all: true }, cleanup).catch(() => {});
      await client.unary('Tasks.Wait', task, cleanup).catch(() => {});
      throw error;
    } finally {
      await client.unary('Tasks.Delete', task, cleanup);
    }
  } finally {
    await client.unary('Containers.Delete', { id }, cleanup);
  }
}

export interface RunImageOptions extends Omit<RunOptions, 'spec' | 'rootfs' | 'snapshotKey' | 'image'> {
  image: string;
  args?: string[];
  env?: Record<string, string>;
  cwd?: string;
  user?: { uid: number; gid: number };
}

export async function runImage(client: ContainerdClient, opts: RunImageOptions) {
  const snapshotter = opts.snapshotter ?? 'native';
  const { parent, config } = await prepareImage(client, opts.image, opts);
  const args = opts.args?.length ? opts.args : [...(config.Entrypoint ?? []), ...(config.Cmd ?? [])];
  check(
    args[0] && args.every(s => typeof s === 'string' && !s.includes('\0')),
    'Supply a valid command for this image',
  );
  const cwd = opts.cwd ?? (config.WorkingDir || '/');
  check(posix.isAbsolute(cwd) && !cwd.includes('\0'), 'Use an absolute working directory');
  const user = config.User || '0:0';
  check(opts.user || /^\d+(:\d+)?$/.test(user), 'Supply numeric uid and gid for a named image user');
  const [uid = 0, gid = 0] = user.split(':').map(Number);
  const identity = opts.user ?? { uid, gid };
  for (const id of [identity.uid, identity.gid])
    check(Number.isInteger(id) && id >= 0 && id <= 0xffffffff, 'Use a 32-bit unsigned UID and GID');
  const env = new Map([['PATH', '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin']]);
  for (const pair of config.Env ?? []) {
    const i = pair.indexOf('=');
    if (i > 0) env.set(pair.slice(0, i), pair.slice(i + 1));
  }
  for (const [key, value] of Object.entries(opts.env ?? {})) {
    check(key && !key.includes('=') && typeof value === 'string', 'Invalid environment variable');
    env.set(key, value);
  }
  for (const [key, value] of env)
    check(!key.includes('\0') && !value.includes('\0'), 'Invalid environment variable');
  const spec = {
    ociVersion: '1.1.0',
    root: { path: 'rootfs' },
    process: {
      args,
      user: identity,
      cwd,
      env: Array.from(env, ([k, v]) => k + '=' + v),
      noNewPrivileges: true,
    },
    linux: {
      namespaces: ['mount', 'pid', 'ipc', 'uts', 'network'].map(type => ({ type })),
      maskedPaths: ['/proc/kcore', '/proc/keys', '/proc/timer_list', '/proc/sched_debug'],
      readonlyPaths: ['/proc/bus', '/proc/fs', '/proc/irq', '/proc/sys', '/proc/sysrq-trigger'],
    },
    mounts: [
      { destination: '/proc', type: 'proc', source: 'proc', options: ['nosuid', 'noexec', 'nodev'] },
      {
        destination: '/dev',
        type: 'tmpfs',
        source: 'tmpfs',
        options: ['nosuid', 'strictatime', 'mode=755', 'size=65536k'],
      },
      {
        destination: '/dev/shm',
        type: 'tmpfs',
        source: 'shm',
        options: ['nosuid', 'noexec', 'nodev', 'mode=1777', 'size=65536k'],
      },
    ],
  };
  const key = 'run-' + randomUUID();
  const { mounts } = await client.unary('Snapshots.Prepare', { key, parent, snapshotter }, opts);
  try {
    return await runContainer(client, { ...opts, spec, snapshotKey: key, snapshotter, rootfs: mounts });
  } finally {
    await client.unary(
      'Snapshots.Remove',
      { key, snapshotter },
      { namespace: opts.namespace, lease: '', timeoutMs: 30000 },
    );
  }
}
