# containerd TypeScript — OCI images and Linux containers

Manage OCI images, snapshots and Linux containers with a TypeScript daemon, gRPC client and command line. Connect to an existing containerd socket or start a local daemon in Node.js 22.15+.

Node.js 22.15+ · [`containerd-typescript` on npm](https://www.npmjs.com/package/containerd-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

On Linux, build the checkout and run a local daemon with its own storage directory and socket. The client creates a namespace and stores a short greeting.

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

The last command prints `hello`. The digest in `$id` identifies the stored bytes. To try the [SDK example](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md#use-the-sdk), keep the daemon running in this shell.

When you finish, run `kill "$pid" && wait "$pid"`. The data remains in `$work/root`. Start the daemon with the same paths and socket address to read the greeting again.

To [run an OCI image](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md#run-an-oci-image), use a Linux host with GNU `cp`, `containerd-shim-runc-v2` and `runc`. The [operations guide](docs/operations.md) covers host permissions.

[Image and SDK examples](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md) · [CLI](docs/cli.md) · [SDK reference](docs/sdk.md) · [Development](docs/development.md)
