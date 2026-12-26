import { randomUUID } from 'node:crypto';
import { prepareImage } from './images.js';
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
  const cleanup = { namespace, timeoutMs: 30_000 };
  const call = { namespace, lease, signal, timeoutMs };
  const task = { containerId: id };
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
    call,
  );
  try {
    await client.unary('Tasks.Create', { ...task, rootfs, stdin, stdout, stderr }, call);
    try {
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
  const args = opts.args?.length ? opts.args : [...(config?.Entrypoint ?? []), ...(config?.Cmd ?? [])];
  check(args[0] && args.every(s => typeof s === 'string'), 'Supply a command for this image');
  const user = config?.User || '0:0';
  check(opts.user || /^\d+(:\d+)?$/.test(user), 'Supply numeric uid and gid for a named image user');
  const [uid, gid = 0] = user.split(':').map(Number);
  const env = new Map([['PATH', '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin']]);
  for (const pair of config?.Env ?? []) {
    const i = pair.indexOf('=');
    if (i > 0) env.set(pair.slice(0, i), pair.slice(i + 1));
  }
  for (const [key, value] of Object.entries(opts.env ?? {})) env.set(key, value);
  const spec = {
    ociVersion: '1.1.0',
    root: { path: 'rootfs' },
    process: {
      args,
      user: opts.user ?? { uid, gid },
      cwd: opts.cwd || config?.WorkingDir || '/',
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
    await client.unary('Snapshots.Remove', { key, snapshotter }, { namespace: opts.namespace, timeoutMs: 30000 });
  }
}
