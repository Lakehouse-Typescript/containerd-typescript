# containerd TypeScript compatibility

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

The client uses [containerd API v1.12.0](https://github.com/containerd/containerd/tree/api/v1.12.0/api).
It exposes all 88 public containerd RPCs in the bundled service definitions,
plus gRPC health Check and Watch. With the runtime enabled, the daemon handles 78 of the 88 containerd RPCs
within the scope below, plus both health calls.
The integration suite exercises upstream containerd and ctr 2.4.2 on Linux.

| Area | Daemon behavior |
| --- | --- |
| Version and health | Version, stable server UUID, PID, namespace inode, plugins, Check and Watch |
| Namespaces | Create, get, list, update labels and delete empty namespaces |
| Containers | Persistent OCI specs and extensions, field masks, filters, List and ListStream |
| Images | Named targets, labels, timestamps, conditional deletion, OCI import and export |
| Registries | HTTPS, explicit plain HTTP, anonymous bearer challenges, platform selection, blob verification and push |
| Content | SHA-256, SHA-384 and SHA-512, ranges, resumable writer sessions, offset checks, abort and status |
| Snapshots | Native directory copies, read-only bind views, parent chains, usage, commit and cleanup |
| Mounts | Temporary native bind mounts, read-only views, labels, filtered listing, deactivation and restart recovery |
| Diff | Apply and generate tar, gzip and zstd layers, whiteouts, hard links, symlinks and opaque directories |
| Leases and collection | Resource tracking, lease expiry during collection, graph traversal, dry runs and synchronous cleanup |
| Events | Publish, forward and subscribe, protobuf payloads and shim events |
| Tasks | Runtime-v2 create, start, list, state, wait, signal, exec, delete, resize, close I/O, pause, resume, update, metrics and PID listing |
| Sandboxes | Persistent sandbox metadata through the Store service |
| Transfers | Bidirectional streams for OCI layout archives, registry pull and push |

## Choosing a workflow

* Use `native` as the snapshotter in upstream tools. The TypeScript CLI selects it by default.
* Use a single selected platform for registry pulls. Archive import and export preserve complete OCI descriptor graphs.
* Use numeric image users with `runImage`. The SDK accepts an explicit UID and GID, and `runContainer` takes a complete OCI configuration.
* Use the SDK with an upstream daemon for the sandbox controller, CRIU checkpoints, mount transforms and specialized snapshotters. The TypeScript daemon reports gRPC `UNIMPLEMENTED` for services outside its supported set.
* Use an upstream CRI plugin for Kubernetes workloads. The TypeScript daemon serves the containerd gRPC API.
* Use upstream `ctr --address SOCKET images pull --local` with registry-specific credential helpers, custom host configuration or multi-platform resolution. The SDK accepts an explicit HTTPS authorization header for a selected origin.

The daemon stores its own metadata in SQLite. OCI archives and the gRPC
client provide the interchange paths with Go containerd.
