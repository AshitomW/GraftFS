# GraftFS

GraftFS is a fault-tolerant, high-throughput distributed file system written in Rust 2024 on top of the **Graft** multi-group Raft consensus engine (`../graft`).

## Architecture

GraftFS separates a strongly consistent, multi-group **metadata plane** from a zero-copy binary **data plane**:

- **Metadata Plane (`graftfs-meta`, `graftfs-cluster`)**:
  - `FsMetadataStateMachine` implements `graft_node::StateMachine` with lexicographically ordered keys (`INODE`, `DENTRY`, `EXTENT`, `CHUNK`, `TXN`, `SYS`) and CRC32-verified deterministic snapshots.
  - Small files ($\le 64\text{ KiB}$) inline directly inside metadata entries for single-round-trip latency.
  - Supports $O(1)$ copy-on-write (`cow_clone`) files, recursive immutable directory snapshots (`snapshot_dir`), optimistic generation fencing, multi-group Range 0 sharding, and crash-recoverable 2PC cross-shard `rename`.
  - Linearizable reads via Graft's `LeaseManager` / `ReadIndex`, plus consistent snapshot follower reads via `ClosedTimestampManager`.
- **Parallel Data Plane (`graftfs-proto`, `graftfs-chunk`)**:
  - Binary 24-byte CRC32-protected wire framing (`GF` magic) carrying raw `bytes::Bytes` payloads with zero JSON/base64 bloat.
  - Fixed $4\text{ MiB}$ immutable CAS chunks packaged into self-verifying containers (`GC` magic) with adaptive pure-Rust LZ4 compression, $64\text{ KiB}$ sub-block CRC32 checksums (for low-amplification random reads), and full SHA-256 verification.
- **Self-Healing & Fault Tolerance (`graftfs-cluster`, `graftfs-client`)**:
  - Failure-domain-aware placement (`HealthAwarePlacement`) spanning zones/racks weighted by health and capacity.
  - Client hedged sub-block chunk reads and automatic replica failover.
  - Background chunk scrubber (bit-rot detection + quarantine), auto re-replicator, and race-free two-phase epoch garbage collection.

## Crate Layout

- `crates/graftfs-proto`: Shared error taxonomy, protocol types, adaptive LZ4 codec, and binary wire framing.
- `crates/graftfs-chunk`: Sub-block verifiable `DiskChunkStore` and binary `ChunkServer`.
- `crates/graftfs-meta`: `MetaKeySpace` and `FsMetadataStateMachine` (`graft_node::StateMachine`).
- `crates/graftfs-cluster`: `MetaRpcServer`, `HealthAwarePlacement`, `ClusterCoordinator`, and background worker loops.
- `crates/graftfs-client`: Async `GraftFsClient` SDK (`ClientBuilder`), `MetadataCache`, `TcpMetaTransport`, and pooled `TcpChunkTransport`.
- `crates/graftfs-cli`: `graftfs` CLI (`dev-cluster`, `mkdir`, `ls`, `stat`, `put`, `get`, `rm`, `mv`, `clone`, `snap`).
- `crates/graftfs-sim`: Deterministic simulation cluster (`SimCluster`) running `GraftFsClient` against `graft-sim` + reference oracle chaos tests.

## Building & Running Tests

Requirements: Rust 1.85+ (edition 2024) and Cargo, with `../graft` checked out alongside `graftfs`.

Run formatting, strict Clippy (`#![forbid(unsafe_code)]`, denied `unwrap`/`expect`/`panic`), and all tests across the workspace:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Start a local 3-metadata + 3-chunk cluster with the CLI:

```bash
cargo run -p graftfs-cli -- dev-cluster
```

