# containerd TypeScript

Manage OCI images, snapshots and Linux containers from Node.js. The CLI and gRPC client can use an existing containerd socket or talk to the TypeScript daemon on your machine.

Node.js 22.15+ · [`containerd-typescript` on npm](https://www.npmjs.com/package/containerd-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Store a greeting in a `demo` namespace and read it back. Run these commands from the repository root on Linux. The daemon gets its own socket and storage directory.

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

`content ingest` returns a digest in `$id`. The final command uses that digest to retrieve the original bytes and prints `hello`.

To try the [SDK example](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md#use-the-sdk), keep the daemon running in this shell.

When you’re done, stop the daemon with `kill "$pid" && wait "$pid"`. The greeting stays in `$work/root`, so you can read it again after restarting the daemon with the same paths and socket address.

To [run an OCI image](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md#run-an-oci-image), use a Linux host with GNU `cp`, `containerd-shim-runc-v2` from containerd 2.4 and `runc`. The [operations guide](docs/operations.md) covers host permissions.

## Command line

The daemon and client have separate help screens. Use `node dist/daemon.js --help` for socket and storage settings, and `node dist/ctr.js --help` for client commands. Each accepts `--version` on its own.

[Image and SDK examples](https://github.com/Lakehouse-Typescript/containerd-typescript/blob/main/GUIDE.md) · [CLI](docs/cli.md) · [SDK reference](docs/sdk.md) · [Development](docs/development.md)

## Install from source

From the repository root, install this checkout in a temporary project. The last command prints the version of the installed `containerd` CLI.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/containerd" --version
```
