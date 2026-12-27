import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { fixture } from '../fixture.mjs';
import { readFile, copyFile, mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { ContainerdClient, startContainerd, ociSpec, runImage, status, unpack } from '../../dist/index.js';
import { code, waitFor } from '../helpers.mjs';

const run = promisify(execFile);
const dir = await mkdtemp(join(tmpdir(), 'ct-run-'));
const address = join(dir, 's');
const rootfs = join(dir, 'rootfs');
const log = [];
const options = { address, root: join(dir, 'db'), state: join(dir, 'run'), debug: msg => log.push(msg) };
let server, client;
async function start() {
  server = await startContainerd(options);
  client = new ContainerdClient({ address, timeoutMs: 20000 });
}
async function stop() {
  client?.close();
  await server?.close();
}
const spec = {
  ociVersion: '1.1.0',
  root: { path: rootfs },
  process: {
    user: { uid: 0, gid: 0 },
    cwd: '/',
    args: ['/busybox', 'echo', 'hello from runc'],
    noNewPrivileges: true,
  },
  linux: { namespaces: ['mount', 'pid', 'ipc', 'uts', 'network'].map(type => ({ type })) },
  mounts: [
    { destination: '/proc', type: 'proc', source: 'proc' },
    {
      destination: '/dev',
      type: 'tmpfs',
      source: 'tmpfs',
      options: ['nosuid', 'strictatime', 'mode=755', 'size=65536k'],
    },
  ],
};
try {
  await mkdir(rootfs);
  for (const name of ['dev', 'proc', 'etc', 'tmp', 'sys']) await mkdir(join(rootfs, name));
  await copyFile(process.env.BUSYBOX_PATH || '/usr/bin/busybox', join(rootfs, 'busybox'));
  await start();
  const config = join(dir, 'spec.json');
  await writeFile(config, JSON.stringify(spec));
  const ctr = (...args) =>
    run(process.env.CTR_BINARY, ['--address', address, '--timeout', '20s', ...args], { timeout: 30000 });
  const stream = client.stream('Events.Subscribe', { filters: ['topic==/tasks/exit'] });
  const iterator = stream[Symbol.asyncIterator]();
  const exit = iterator.next();
  exit.catch(() => {});
  await waitFor(() => log.some(line => line.startsWith('Events.Subscribe')));
  assert.equal((await ctr('run', '--config', config, '--rm', 'echo')).stdout.trim(), 'hello from runc');
  const event = (await exit).value;
  assert.equal(unpack(event.event).containerId, 'echo');
  stream.cancel();
  assert.equal(
    (
      await run(process.execPath, ['dist/ctr.js', '-a', address, 'run', '--config', config, 'echo2'])
    ).stdout.trim(),
    'hello from runc',
  );
  const layout = join(dir, 'layout'),
    bundle = join(dir, 'bundle.tar');
  const { name } = await fixture(layout, await readFile(join(rootfs, 'busybox')));
  await run('tar', ['-cf', bundle, '-C', layout, '.']);
  const cli = (...args) => run(process.execPath, ['dist/ctr.js', '-a', address, ...args], { timeout: 30000 });
  await cli('images', 'import', bundle);
  assert.equal((await cli('run', name, 'from-image')).stdout, 'hello world\n');
  await assert.rejects(cli('run', name, 'from-image', '--', '/busybox', 'sh', '-c', 'exit 23'), { code: 23 });
  assert.equal((await cli('snapshots', 'list', '--quiet', 'kind==active')).stdout, '');
  const abort = new AbortController();
  const running = runImage(client, {
    id: 'cancel',
    image: name,
    args: ['/busybox', 'sleep', '60'],
    signal: abort.signal,
  });
  const stopped = assert.rejects(running, code(status.CANCELLED));
  try {
    await waitFor(async () =>
      (await client.unary('Tasks.List', {})).tasks.some(task => task.id === 'cancel' && task.status === 'RUNNING'),
    );
    const { container } = await client.unary('Containers.Get', { id: 'cancel' });
    const snapshot = { snapshotter: 'native', key: container.snapshotKey };
    await assert.rejects(
      client.unary('Snapshots.Commit', { ...snapshot, name: 'busy' }),
      code(status.FAILED_PRECONDITION),
    );
    await assert.rejects(client.unary('Snapshots.Remove', snapshot), code(status.FAILED_PRECONDITION));
    await assert.rejects(
      client.unary('Containers.Update', {
        container: { id: 'cancel' },
        updateMask: { paths: ['snapshot_key'] },
      }),
      code(status.FAILED_PRECONDITION),
    );
  } finally {
    abort.abort();
    await stopped;
  }
  assert.deepEqual(await client.listContainers(), []);
  assert.equal((await cli('snapshots', 'list', '--quiet', 'kind==active')).stdout, '');
  const early = new AbortController();
  const startIndex = log.length;
  const creating = runImage(client, {
    id: 'early',
    image: name,
    args: ['/busybox', 'sleep', '60'],
    signal: early.signal,
  });
  const cancelled = assert.rejects(creating, code(status.CANCELLED));
  await waitFor(() => log.slice(startIndex).some(line => line.startsWith('Tasks.Create ')));
  early.abort();
  await cancelled;
  assert.deepEqual(await client.listContainers(), []);
  assert.deepEqual((await client.unary('Tasks.List', {})).tasks, []);
  assert.equal((await cli('snapshots', 'list', '--quiet', 'kind==active')).stdout, '');
  const id = 'long-lived',
    task = { containerId: id };
  spec.process.args = ['/busybox', 'sleep', '60'];
  await client.unary('Containers.Create', {
    container: { id, runtime: { name: 'io.containerd.runc.v2' }, spec: ociSpec(spec) },
  });
  const created = await client.unary('Tasks.Create', task);
  assert.ok(created.pid);
  assert.equal((await client.unary('Tasks.Get', task)).process.status, 'CREATED');
  await client.unary('Tasks.Start', task);
  await stop();
  await start();
  assert.equal((await client.unary('Tasks.List', {})).tasks[0].pid, created.pid);
  assert.equal((await client.unary('Tasks.Get', task)).process.status, 'RUNNING');
  const exec = { ...task, execId: 'exit7' };
  await client.unary('Tasks.Exec', {
    ...exec,
    spec: ociSpec({ ...spec.process, args: ['/busybox', 'sh', '-c', 'exit 7'] }, 'Process'),
  });
  await client.unary('Tasks.Start', exec);
  assert.equal((await client.unary('Tasks.Wait', exec)).exitStatus, 7);
  await client.unary('Tasks.DeleteProcess', exec);
  await client.unary('Tasks.Kill', { ...task, signal: 9 });
  assert.equal((await client.unary('Tasks.Wait', task)).exitStatus, 137);
  await client.unary('Tasks.Delete', task);
  await client.unary('Containers.Delete', { id });
  assert.deepEqual(await client.listContainers(), []);
  assert.deepEqual((await client.unary('Tasks.List', {})).tasks, []);
  console.log('runtime checks passed');
} catch (err) {
  console.error(log.join('\n'));
  throw err;
} finally {
  await stop();
  await rm(dir, { recursive: true, force: true });
}
