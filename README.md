# containerd TypeScript — Linux containers and OCI images

Manage OCI images, snapshots, and Linux containers with a TypeScript daemon, gRPC SDK, and CLI for containerd. Run the daemon on Node.js 22.15+ with native snapshots and runtime-v2 tasks, or connect the SDK to an existing containerd socket.

[Quick start](#quick-start) · [Run an image](#run-an-oci-image) · [Features](FEATURES.md) · [CLI](docs/cli.md) · [SDK](docs/sdk.md) · [Operations](docs/operations.md) · [Development](docs/development.md)

## Quick start

From a source checkout, build the package and run a local daemon. These commands
use a private directory and an explicit socket so both clients reach the same daemon.

```sh
npm ci
npm run build
work=$(mktemp -d)
export CONTAINERD_ADDRESS="$work/containerd.sock"
node dist/daemon.js --root "$work/root" --state "$work/state" &
pid=$!
while [ ! -S "$CONTAINERD_ADDRESS" ] && kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
node dist/ctr.js version
node dist/ctr.js namespaces create demo team=local
id=$(printf 'hello\n' | node dist/ctr.js -n demo content ingest greeting)
node dist/ctr.js -n demo content get "$id"
```

The last command prints `hello`. The ingest command returns a content digest
in `$id`, so you can fetch the same bytes again by that digest. Keep this
shell open for the following commands so it retains the socket address.

To verify the content after a restart, keep `$id` in this shell. Start the
daemon with the same paths and repeat `node dist/ctr.js -n demo content get "$id"`.
The stored bytes still print `hello`. The digest identifies the content and
`-n demo` selects the namespace that owns it.

With upstream `ctr` installed, `ctr -n demo content list` shows the same digest.
Use `kill "$pid" && wait "$pid"` to close the daemon and keep the data in
`$work/root`. Start it again with the same root, state and address to resume.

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

Keep the daemon from the [quick start](#quick-start) running. In the shell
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

## License

[Apache License 2.0](LICENSE). See [third-party notices](THIRD_PARTY_NOTICES).
