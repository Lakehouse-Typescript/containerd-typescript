# TypeScript SDK

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Connect to a daemon](#connect-to-a-daemon) · [Stream content](#stream-content) · [Subscribe to events](#subscribe-to-events) · [Images and tasks](#images-and-tasks) · [Inspect a committed snapshot](#inspect-a-committed-snapshot) · [Embed the daemon](#embed-the-daemon)

## Connect to a daemon

Import `containerd-typescript/client` for the gRPC client. An explicit address
takes priority over `CONTAINERD_ADDRESS`, which defaults to
`/run/containerd/containerd.sock`. Set the socket explicitly for a local
TypeScript daemon. A namespace defaults to `CONTAINERD_NAMESPACE` or `default`.

```ts
import { ContainerdClient, type Request } from 'containerd-typescript/client';

using client = new ContainerdClient({
  address: '/tmp/my-runtime/containerd.sock',
  namespace: 'demo',
  timeoutMs: 10_000,
});

const query: Request<'Containers.List'> = {
  filters: ['labels."app.name"=="worker",runtime.name==io.containerd.runc.v2'],
};
const { containers } = await client.unary('Containers.List', query);
console.log(containers.map(c => c.id));
```

The first argument selects the request and response types. Use camel case for
protobuf fields, decimal strings for 64-bit integers and enum names for
statuses and actions. The protobuf `Any` type has `type_url` and `value`.
The helpers `pack`, `unpack` and `ociSpec` handle known protobuf and OCI types.

* `unary` returns a promise for a single response.
* `stream` returns a readable gRPC stream with asynchronous iteration and `cancel()`.
* `duplex` opens a bidirectional gRPC stream for `Content.Write` or `Streaming.Stream`.
* Per-call options include `namespace`, `lease`, `timeoutMs` and `signal`.
* `pullImage` and `pushImage` use the client timeout for each registry request,
  including the response body. Pass `timeoutMs` to override it for a transfer.
* Use `client.close()` in a `finally` block as an alternative to `using`.

## Stream content

```ts
import { createReadStream } from 'node:fs';

await client.withLease(async options => {
  const result = await client.writeBlob(createReadStream('./layer.tar'), {
    ...options,
    ref: 'local-layer',
    labels: { 'containerd.io/gc.root': 'keep' },
  });
  for await (const data of client.readBlob(result.digest, { ...options, size: 64 })) {
    console.log(data.toString('hex'));
  }
});
```

For a resumable upload, open `client.duplex('Content.Write')`, send
`{ action: 'STAT', ref }` and read the acknowledged offset. Resume the source
at that byte, send each WRITE at the acknowledged offset and finish with
COMMIT. An explicit offset of zero starts the file again. A failed size or
digest check leaves the ingest available for retry or `Content.Abort`.
The helper `writeBlob` starts at byte zero. A duplicate commit returns
`status.ALREADY_EXISTS`.

## Subscribe to events

The upstream event service covers all namespaces. Add a namespace selector
for a scoped subscription. Commas combine selectors within a filter. The
filter array accepts matches from any entry.

```ts
import { unpack } from 'containerd-typescript/client';

const events = client.stream('Events.Subscribe', {
  filters: ['namespace==demo,topic==/tasks/exit'],
}, { timeoutMs: 60_000 });
try {
  for await (const envelope of events) {
    if (envelope.event) console.log(unpack(envelope.event));
    break;
  }
} finally {
  events.cancel();
}
```

## Images and tasks

`pullImage` and `unpackImage` prefer an explicit platform match in an image
index. They also follow nested indexes and read the image configuration for
entries that omit the platform. The default is the host OS and architecture.
Pass `platform: { os: 'linux', architecture: 'arm64' }` to select another target.

```ts
import { importImages, runImage } from 'containerd-typescript/client';

const names = await client.withLease(options =>
  importImages(client, createReadStream('./busybox.oci.tar'), { ...options, unpack: true })
);
const result = await runImage(client, {
  id: 'hello',
  image: names[0]!,
  args: ['/bin/echo', 'hello'],
  stdout: 'file:///tmp/my-runtime/hello.log',
  stderr: 'file:///tmp/my-runtime/hello.log',
});
console.log(result.exitStatus);
```

`runImage` prepares a disposable native snapshot and uses the image entrypoint,
command, environment, numeric user and working directory by default. The
`args` option supplies the complete command. The generated OCI specification
uses private Linux namespaces, including a private network namespace.
Use an absolute `cwd` and unsigned 32-bit values for `user.uid` and `user.gid`.
`runContainer` accepts a caller-supplied OCI spec and optional rootfs mounts.
An abort during container or task creation waits for the creation response
so the helper can release the resources it owns. Set `timeoutMs` to bound each RPC.
For a long-lived task, call `Containers.Create`, `Tasks.Create` and
`Tasks.Start` individually. Use `Tasks.Wait`, `Tasks.Delete` and
`Containers.Delete` to complete its lifecycle.

## Inspect a committed snapshot

Run this example in the daemon's mount namespace with a committed native
snapshot named `base`. The view keeps its parent available during inspection.

```ts
import { readdir } from 'node:fs/promises';

const view = { snapshotter: 'native', key: 'inspection' };
const { mounts } = await client.unary('Snapshots.View', { ...view, parent: 'base' });
try {
  const name = 'inspect-base';
  const { info } = await client.unary('Mounts.Activate', { name, temporary: true, mounts });
  try {
    console.log(await readdir(info!.system[0]!.source));
  } finally {
    await client.unary('Mounts.Deactivate', { name });
  }
} finally {
  await client.unary('Snapshots.Remove', view);
}
```

## Embed the daemon

```ts
import { startContainerd } from 'containerd-typescript';

await using server = await startContainerd({
  root: '/tmp/my-runtime/root',
  state: '/tmp/my-runtime/state',
  address: '/tmp/my-runtime/containerd.sock',
  runtime: false,
});
const plan = await server.collectGarbage('demo');
console.log(plan);
```

`runtime: false` selects image, content, snapshot and metadata workflows.
The default enables task RPCs. Each call to `server.close()` shares the same
shutdown promise. See [operations](operations.md) for storage and cleanup.
