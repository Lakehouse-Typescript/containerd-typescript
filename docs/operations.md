# Operations

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

## Data and access

Use a dedicated data root and a private directory for the socket and state.
A fresh directory gets mode 0700. The gRPC and shim event sockets get mode
0600. A connection grants administrative control over the daemon, including
the ability to launch OCI tasks with its host privileges. Give socket access
only to trusted local operators. Namespaces organize resources within this
trust boundary. Use trusted images and OCI configurations.

The CLI daemon defaults to `$XDG_DATA_HOME/containerd-typescript` or
`$HOME/.local/share/containerd-typescript`. Its state directory defaults to
`ROOT/state`. The gRPC address defaults to `STATE/containerd.sock`. Pass
`--address` or set `CONTAINERD_ADDRESS` for an explicit socket. The client
defaults to the upstream address, so set the same address in both shells.

```sh
export CONTAINERD_ADDRESS="$HOME/.local/share/containerd-typescript/state/containerd.sock"
containerd --debug
```

Use `ctr health` and `ctr plugins list` from the second shell. Both
installed clients accept `-a` and `-n`. In the upstream client, specify
`--snapshotter native` or set `CONTAINERD_SNAPSHOTTER=native`. The upstream
version command displays the independent client and server version strings.

## Runtime

The task service starts the host's `containerd-shim-runc-v2` using the
containerd 2.4 bootstrap protocol. It sends task API v3 requests over ttrpc
and consumes shim events on a private socket. Set up Linux namespace, mount
and cgroup permissions for the selected OCI spec. The shim spawns `runc`.
The isolated development test uses a private user namespace, a single
UID/GID mapping and a minimal OCI spec.

The CLI's `run` command collects combined stdout and stderr in a private
temporary file and prints them upon exit. Its exit code follows the task.
Use the SDK's FIFO options or upstream `ctr` for interactive I/O.
Use `--metadata-only` to serve storage and metadata with the task and mount
services disabled.

## Temporary mounts

`Mounts.Activate` accepts a single native bind from `Snapshots.Prepare` or
`Snapshots.View` in the same namespace with `temporary: true`. The host
needs util-linux `mount` and `umount` plus permission to bind and remount.
The returned `info.system[0].source` is a directory in the daemon's mount
namespace. Views use a kernel-enforced read-only bind. Temporary binds use
`nosuid` and `nodev` and expose the snapshot directory itself.

Call `Mounts.Deactivate` before committing, replacing or removing its
snapshot. An activation created under a lease is eligible for collection
after that lease expires or is deleted. Explicitly managed activations stay
available until deactivation. Restart in the same mount namespace to keep
live mounts. Startup removes records for detached mounts.

## Persistence and recovery

SQLite stores resource metadata under `ROOT/metadata.db` with an exclusive
writer and a write-ahead log. The content store links identical blobs across
namespaces. Prepared snapshots use per-snapshot directory trees under
`ROOT/snapshots`. Layer application builds a private tree, applies whiteouts,
checks paths, then swaps the completed tree into place. Set
`maxLayerBytes` on the embedded server to adjust the 8 GiB uncompressed
per-layer limit. Archive imports have a 16 GiB default file-data limit
adjustable through `maxBytes`.

For a restart, preserve the same absolute root, state and socket paths. The
daemon reconnects to surviving shims through their recorded addresses.
SIGINT and SIGTERM close the listeners and database. Startup handles stale
sockets and recovers an interrupted snapshot swap. Keep live task state and
the runtime namespace available across daemon restarts. For a cold backup,
stop tasks, close the daemon and copy the entire data root and state together.

Startup checks saved ingest offsets against their files and clears records
for missing files. Query `Content.Status` after reconnecting to resume at the
recovered offset. Delete a task before changing, committing or removing its
native root filesystem snapshot.

## Collection

Collection follows image targets, native snapshot parents, container snapshot
keys, active leases, explicit `containerd.io/gc.root` pins and reference labels
such as `containerd.io/gc.ref.content.0` and
`containerd.io/gc.ref.snapshot.native`. Open views and active snapshots
retain their parent chains. Unfinished ingests remain available through
`Content.ListStatuses` and `Content.Abort`.

Set the lease label `containerd.io/gc.expire` to an RFC 3339 timestamp with a
time zone, such as `2030-01-01T00:00:00Z`. Collection retains the lease when
the timestamp fails format validation.

```ts
const preview = await server.collectGarbage('demo');
console.log(preview.content, preview.snapshots, preview.leases);
```

After review, `server.collectGarbage('demo', { dryRun: false })` computes a
fresh plan and removes eligible records in that namespace. Image and lease
deletion with `sync: true` also runs collection. Use leases for in-flight
operations and pins for independent content you intend to keep.
