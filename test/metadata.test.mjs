import test from 'node:test';
import assert from 'node:assert/strict';
import { stat } from 'node:fs/promises';
import { startContainerd, ociSpec, pack, unpack, status } from '../dist/index.js';
import { setup, code, collect, waitFor } from './helpers.mjs';

const spec = ociSpec({ ociVersion: '1.1.0', process: { args: ['/busybox', 'true'] } });
const runtime = { name: 'io.containerd.runc.v2' };
const target = {
  mediaType: 'application/vnd.oci.image.manifest.v1+json',
  size: '100',
  digest: 'sha256:' + 'a'.repeat(64),
};

test('private socket, service health and stable UUID across clean restart', async t => {
  const app = await setup(t);
  const c = app.client;
  assert.equal((await stat(app.address)).mode & 0o777, 0o600);
  assert.equal((await c.version()).revision, 'containerd-typescript');
  const { uuid } = await c.unary('Introspection.Server', {});
  assert.match(uuid, /^[0-9a-f-]{36}$/);
  assert.equal(
    (await c.unary('Health.Check', { service: 'containerd.services.tasks.v1.Tasks' })).status,
    'SERVING',
  );
  await assert.rejects(c.unary('Health.Check', { service: 'unknown' }), code(status.NOT_FOUND));
  const { plugins } = await c.unary('Introspection.Plugins', {
    filters: ['type==io.containerd.snapshotter.v1,id==native'],
  });
  assert.equal(plugins.length, 1);
  assert.deepEqual((await c.unary('Introspection.PluginInfo', plugins[0])).plugin, plugins[0]);
  await assert.rejects(startContainerd({ ...app.config, address: app.address + '2' }), /locked|busy/i);
  assert.strictEqual(app.server.close(), app.server.close());
  await app.restart();
  assert.equal((await app.client.unary('Introspection.Server', {})).uuid, uuid);
});

test('namespaces isolate records and survive a restart with binary Any extensions', async t => {
  const app = await setup(t);
  const c = app.client;
  const ns = { namespace: 'team-1' };
  const namespace = { name: ns.namespace, labels: { 'team.id': 'abc', keep: '1' } };
  await c.unary('Namespaces.Create', { namespace });
  await assert.rejects(c.unary('Namespaces.Create', { namespace }), code(status.ALREADY_EXISTS));
  await assert.rejects(
    c.unary('Namespaces.Create', { namespace: { name: '../bad' } }),
    code(status.INVALID_ARGUMENT),
  );
  const changed = await c.unary('Namespaces.Update', {
    namespace: { name: ns.namespace },
    updateMask: { paths: ['labels.team.id'] },
  });
  assert.deepEqual(changed.namespace.labels, { keep: '1' });
  const ext = { 'company.example/test': { type_url: 'test', value: Buffer.from([0, 1, 254]) } };
  await c.unary('Containers.Create', { container: { id: 'web', runtime, spec, extensions: ext } }, ns);
  assert.deepEqual(await c.listContainers(), []);
  await assert.rejects(c.unary('Namespaces.Delete', { name: ns.namespace }), code(status.FAILED_PRECONDITION));
  await app.restart();
  const { container } = await app.client.unary('Containers.Get', { id: 'web' }, ns);
  assert.deepEqual(unpack(container.spec), unpack(spec));
  assert.deepEqual(container.extensions, ext);
  await app.client.unary('Containers.Delete', { id: 'web' }, ns);
  await app.client.unary('Namespaces.Delete', { name: ns.namespace });
  assert.deepEqual((await app.client.unary('Namespaces.List', {})).namespaces, []);
});

test('container labels, quoted paths, alternatives, RE2 and stream filters', async t => {
  const { client: c } = await setup(t);
  for (const id of ['worker-2', 'worker-1', 'docker']) {
    await c.unary('Containers.Create', {
      container: { id, spec, runtime, labels: { 'app.name': 'a,b', env: 'prod' } },
    });
  }
  const ids = (await c.listContainers(['id~=^worker,labels."app.name"=="a,b"', 'id==missing'])).map(r => r.id);
  assert.deepEqual(ids, ['worker-1', 'worker-2']);
  const changed = await c.unary('Containers.Update', {
    container: { id: 'docker', labels: { env: 'dev' } },
    updateMask: { paths: ['labels.env'] },
  });
  assert.equal(changed.container.labels['app.name'], 'a,b');
  const rows = await collect(
    c.stream('Containers.ListStream', { filters: ['runtime.name==io.containerd.runc.v2,labels.env!=prod'] }),
  );
  assert.deepEqual(
    rows.map(r => r.container.id),
    ['docker'],
  );
  for (const filter of ['id=broken', 'id==', 'id~=[', 'labels.', 'id==x,']) {
    await assert.rejects(c.listContainers([filter]), code(status.INVALID_ARGUMENT));
  }
  for (const patch of [
    { id: '.foo' },
    { spec: null },
    { runtime: {} },
    { snapshotKey: 'test' },
    { labels: { big: 'x'.repeat(4096) } },
  ]) {
    await assert.rejects(
      c.unary('Containers.Create', { container: { id: 'other', spec, runtime, ...patch } }),
      code(status.INVALID_ARGUMENT),
    );
  }
  await assert.rejects(
    c.unary('Containers.Update', { container: { id: 'docker' }, updateMask: { paths: ['runtime'] } }),
    code(status.INVALID_ARGUMENT),
  );
});

test('image targets, masked updates, compare-and-delete and lease resources', async t => {
  const { client: c } = await setup(t);
  const name = 'example.local/repo:tag';
  await c.withLease(async opts => {
    await c.unary('Images.Create', { image: { name, target }, sourceDateEpoch: { seconds: '1' } }, opts);
    const { image } = await c.unary('Images.Update', {
      image: { name, labels: { a: '1' } },
      updateMask: { paths: ['labels'] },
    });
    assert.equal(image.target.digest, target.digest);
    assert.equal(image.createdAt.seconds, '1');
    const id = opts.lease;
    const resource = { type: 'content', id: target.digest };
    await c.unary('Leases.AddResource', { id, resource });
    await c.unary('Leases.AddResource', { id, resource });
    assert.equal((await c.unary('Leases.ListResources', { id })).resources.length, 2);
    await c.unary('Leases.DeleteResource', { id, resource });
    await assert.rejects(
      c.unary('Leases.AddResource', { id, resource: { type: 'content', id: 'bad' } }),
      code(status.INVALID_ARGUMENT),
    );
    await assert.rejects(
      c.unary('Images.Delete', { name, target: { digest: 'different' } }),
      code(status.NOT_FOUND),
    );
    assert.equal((await c.listImages(['labels.a'])).length, 1);
    await c.unary('Images.Delete', { name, target });
    assert.deepEqual((await c.unary('Leases.ListResources', { id })).resources, []);
  });
  assert.deepEqual((await c.unary('Leases.List', {})).leases, []);
  await assert.rejects(
    c.unary('Images.Create', { image: { name, target: { ...target, size: '0' } } }),
    code(status.INVALID_ARGUMENT),
  );
});

test('sandbox records use the namespace and support field updates', async t => {
  const { client: c } = await setup(t);
  const sandbox = { sandboxId: 'pod-1', sandboxer: 'example', runtime, spec };
  await c.unary('Store.Create', { sandbox });
  await c.unary('Store.Update', {
    sandbox: { sandboxId: 'pod-1', labels: { team: 'dev' } },
    fields: ['labels.team'],
  });
  const { list } = await c.unary('Store.List', { filters: ['labels.team==dev'] });
  assert.equal(list[0].runtime.name, runtime.name);
  assert.equal((await c.unary('Store.Get', { sandboxId: 'pod-1' })).sandbox.sandboxer, 'example');
  await c.unary('Store.Delete', { sandboxId: 'pod-1' });
});

test('event subscriptions select namespace, topic and decoded fields and cancel promptly', async t => {
  const app = await setup(t);
  const c = app.client;
  const controller = new AbortController();
  const events = c.stream(
    'Events.Subscribe',
    { filters: ['namespace==blue,topic==/containers/create,event.id==ok'] },
    { signal: controller.signal },
  );
  const iter = events[Symbol.asyncIterator]();
  const result = iter.next();
  await waitFor(() => app.log.some(line => line.startsWith('Events.Subscribe')));
  const event = pack('containerd.events.ContainerCreate', { id: 'ok' });
  await c.unary('Events.Publish', { topic: '/containers/create', event });
  await c.unary('Containers.Create', { container: { id: 'ok', runtime, spec } }, { namespace: 'blue' });
  const { value } = await result;
  assert.equal(value.namespace, 'blue');
  assert.equal(unpack(value.event).id, 'ok');
  controller.abort();
  await assert.rejects(iter.next(), code(status.CANCELLED));
  await assert.rejects(
    c.unary('Events.Publish', { topic: 'missing-slash', event }),
    code(status.INVALID_ARGUMENT),
  );
});

test('label filters preserve value case and literal map keys', async t => {
  const { client } = await setup(t);
  const labels = { kind: 'Job', appName: 'worker', 'build.id': 'test' };
  await client.unary('Containers.Create', { container: { id: 'one', spec, runtime, labels } });
  assert.equal((await client.listContainers(['labels.kind==Job,labels.build.id==test'])).length, 1);
  assert.deepEqual(await client.listContainers(['labels.kind==job', 'labels.app_name']), []);
});
