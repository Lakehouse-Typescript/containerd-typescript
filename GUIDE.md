# containerd image, SDK and development guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Client SDK](#use-the-sdk) · [Local build](#install-a-local-build) · [Development](#development)

Use the [local daemon and namespace](README.md#quick-start) for these examples. Keep the shell open and run the shutdown command once you finish.

## Run an OCI image

The native snapshotter uses GNU `cp`. Running tasks also uses
`containerd-shim-runc-v2` from containerd 2.4 and `runc` on the daemon's PATH.
Use a Linux environment with permission to create namespaces and bind mounts.
The [operations guide](docs/operations.md) covers privileges, socket access
and the isolated runtime test.

```sh
node dist/ctr.js -n demo images import ./busybox.oci.tar
node dist/ctr.js -n demo images list --quiet
node dist/ctr.js -n demo run example.local/busybox:latest hello -- /bin/echo hello
```

Use a reference printed by the list command. The CLI also accepts
`images pull REGISTRY/REPOSITORY:TAG` and `run --config ./config.json ID`.

## Use the SDK

Keep the daemon from the [quick start](README.md#quick-start) running. In the shell
where you exported `CONTAINERD_ADDRESS`, run this TypeScript example to write
and read a blob in the `demo` namespace. It prints `a second greeting`.

For a separate application, install the archive from [a local build](#install-a-local-build)
in that project and point `CONTAINERD_ADDRESS` at the socket of your chosen daemon.
The example uses `using` to close the client. For Node.js 22, compile it with
TypeScript targeting ES2022 or use `client.close()` in a `finally` block.

```ts
import { ContainerdClient } from 'containerd-typescript/client';

using client = new ContainerdClient({ namespace: 'demo' });
const { digest } = await client.writeBlob(Buffer.from('a second greeting\n'));
for await (const chunk of client.readBlob(digest)) process.stdout.write(chunk);
```

The client reads `CONTAINERD_ADDRESS` and `CONTAINERD_NAMESPACE`.
The [SDK guide](docs/sdk.md) shows how to embed the daemon, subscribe to
events, manage leases and use typed RPCs.

Pass `{ signal }` to `client.version`, `unary`, `stream` or `duplex`.
Caller cancellation preserves the gRPC `status.CANCELLED` code and the
original abort reason in `error.cause`.

## Install a local build

```sh
npm pack
npm install --global ./containerd-typescript-0.1.0.tgz
containerd --help
ctr --help
```

The package installs `containerd`, `containerd-ts`, `containerd-typescript`,
`ctr`, `ctr-ts` and `ctr-typescript`. A project-local installation keeps
these commands in `node_modules/.bin` alongside the host tools.
See the [command-line guide](docs/cli.md) for a local session and version checks.

## Development

```sh
npm run typecheck
npm test
npm run test:interop
npm run test:package
```

See [development](docs/development.md) for the Linux interoperability fixtures
and protocol generation.

### Recover a layer replacement

The recovery fixtures interrupt a layer replacement and restart the daemon.
Check that startup reclaims stale sockets, preserves committed state and
leaves unrelated listeners in place.

```sh
npm run build
node --test test/recovery.test.mjs
```
