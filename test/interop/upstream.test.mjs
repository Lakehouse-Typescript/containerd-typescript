import test from 'node:test';
import { spawn, execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { buffer } from 'node:stream/consumers';
import { once } from 'node:events';
import assert from 'node:assert/strict';
import { ContainerdClient, ociSpec } from '../../dist/client.js';
import { setup, waitFor } from '../helpers.mjs';
import { digest, fixture } from '../fixture.mjs';

const run = promisify(execFile);
const ctr = process.env.CTR_BINARY || '/usr/bin/ctr';
const containerd = process.env.CONTAINERD_BINARY || '/usr/bin/containerd';
const isolated = [
  '--user',
  '--map-root-user',
  '--mount',
  '--propagation',
  'private',
  '--pid',
  '--fork',
  '--kill-child',
  '--mount-proc',
  'sh',
  '-ec',
  'mount -t tmpfs tmpfs /run; export XDG_RUNTIME_DIR=/run/user/0; mkdir -p -m 700 "$XDG_RUNTIME_DIR"; exec "$@"',
  'sh',
];

test(
  'upstream ctr manages records, snapshots, labels, OCI import and export in both transfer modes',
  { timeout: 120000 },
  async t => {
    const { dir, address, client } = await setup(t);
    const cmd = async (...args) =>
      (
        await run(ctr, ['--address', address, '--connect-timeout', '10s', '--timeout', '30s', ...args], {
          timeout: 35000,
        })
      ).stdout;
    assert.match(await cmd('version'), /containerd-typescript/);
    await cmd('namespaces', 'create', 'test');
    await cmd('namespaces', 'label', 'test', 'team=local');
    assert.match(await cmd('namespaces', 'list'), /team=local/);
    await cmd('leases', 'create', '--id', 'test');
    assert.match(await cmd('leases', 'ls'), /test/);
    await cmd('containers', 'create', '--rootfs', dir, 'sample', '/bin/sh');
    await cmd('containers', 'label', 'sample', 'team=dev');
    assert.equal((await client.listContainers(['labels.team==dev']))[0].id, 'sample');
    await cmd('containers', 'rm', 'sample');
    const layout = join(dir, 'layout'),
      file = join(dir, 'bundle.tar');
    const { name, manifest, chain } = await fixture(layout);
    await run('tar', ['-cf', file, '-C', layout, '.']);
    for (const mode of [['--local'], []]) {
      const ns = mode.length ? 'classic' : 'transfer';
      const c = (...args) => cmd('-n', ns, ...args);
      await c('images', 'import', ...mode, '--snapshotter', 'native', file);
      assert.match(await c('images', 'ls'), new RegExp(manifest.digest));
      const mounts = JSON.parse(
        await c('snapshots', '--snapshotter', 'native', 'view', '--mounts', 'view', chain),
      );
      assert.equal(await readFile(join(mounts[0].Source, 'hello'), 'utf8'), 'hello world\n');
      const copy = join(dir, ns + '.tar');
      await c('images', 'export', ...mode, copy, name);
      const result = await run('tar', ['-xOf', copy, 'index.json']);
      assert.equal(JSON.parse(result.stdout).manifests[0].digest, manifest.digest);
    }
  },
);

test('SDK uses the Go daemon over an isolated socket', { timeout: 90000 }, async t => {
  const dir = await mkdtemp(join(tmpdir(), 'cts-go-'));
  const address = join(dir, 's');
  const config = join(dir, 'config.toml');
  await writeFile(
    config,
    'version = 3\ndisabled_plugins = ["io.containerd.grpc.v1.cri","io.containerd.cri.v1.runtime","io.containerd.cri.v1.images"]\n',
  );
  const daemon = spawn(
    'unshare',
    [
      ...isolated,
      containerd,
      '--config',
      config,
      '--root',
      join(dir, 'root'),
      '--state',
      join(dir, 'state'),
      '--address',
      address,
    ],
    { stdio: ['ignore', 'ignore', 'pipe'] },
  );
  let log = '';
  daemon.stderr.on('data', data => {
    log = (log + data).slice(-4000);
  });
  const ended = once(daemon, 'exit');
  const client = new ContainerdClient({ address, namespace: 'interop', timeoutMs: 15000 });
  t.after(async () => {
    client.close();
    daemon.kill('SIGKILL');
    await ended;
    await rm(dir, { recursive: true, force: true });
  });
  await waitFor(async () => {
    if (daemon.exitCode != null) throw new Error(log);
    return stat(address).then(
      s => s.isSocket(),
      () => false,
    );
  });
  assert.match((await client.version()).version, /^v?2\./);
  await client.unary('Namespaces.Create', { namespace: { name: 'interop' } });
  await client.withLease(async opts => {
    const data = Buffer.alloc(1_000_999, 34);
    const { digest: id } = await client.writeBlob(data, { ...opts, expected: digest(data), total: data.length });
    assert.deepEqual(await buffer(client.readBlob(id, opts)), data);
    const { mounts } = await client.unary('Snapshots.Prepare', { key: 'part', snapshotter: 'native' }, opts);
    assert.equal(mounts[0].type, 'bind');
    await client.unary(
      'Containers.Create',
      {
        container: {
          id: 'example',
          runtime: { name: 'io.containerd.runc.v2' },
          spec: ociSpec({ ociVersion: '1.1.0' }),
        },
      },
      opts,
    );
    assert.equal((await client.listContainers())[0].id, 'example');
    assert.deepEqual(await client.listContainers(['image']), []);
    const name = 'example.local/filters:latest';
    const target = {
      digest: id, size: String(data.length), mediaType: 'application/vnd.oci.image.manifest.v1+json',
      annotations: { 'org.opencontainers.image.title': 'example' },
    };
    await client.unary('Images.Create', { image: { name, target } }, opts);
    const selected = await client.listImages(['target.mediatype==' + target.mediaType + ',annotations.org.opencontainers.image.title==example']);
    assert.deepEqual(selected.map(image => image.name), [name]);
  });
});

test(
  'isolated runtime-v2 shim runs ctr, reconnects, executes and returns exit statuses',
  { timeout: 120000 },
  async () => {
    const file = fileURLToPath(new URL('./runtime.mjs', import.meta.url));
    const { stdout } = await run('unshare', [...isolated, process.execPath, file], {
      timeout: 100000,
      env: { ...process.env, CTR_BINARY: ctr },
    });
    assert.match(stdout, /runtime checks passed/);
  },
);

test('upstream ctr pulls and pushes through the transfer service on loopback', { timeout: 90000 }, async t => {
  const { registry } = await import('../registry.mjs');
  const { address, dir, client } = await setup(t);
  const { pull, push, manifest, written } = await registry(t, dir);
  const cmd = (...args) =>
    run(ctr, ['--address', address, '--timeout', '30s', 'images', ...args], { timeout: 40000 });
  await cmd('pull', '--plain-http', '--snapshotter', 'native', pull);
  assert.equal((await client.listImages())[0].target.digest, manifest.digest);
  await cmd('push', '--plain-http', push, pull);
  assert.equal(digest(written.get('manifest')), manifest.digest);
});

test(
  'temporary snapshot mounts enforce read-only views, recover on restart and release with leases',
  { timeout: 90000 },
  async () => {
    const file = fileURLToPath(new URL('./mounts.mjs', import.meta.url));
    const { stdout } = await run('unshare', [...isolated, process.execPath, file], { timeout: 80000 });
    assert.match(stdout, /mount checks passed/);
  },
);
