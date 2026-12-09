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

## Benchmarks

Run all Criterion microbenchmarks and the 3-node release cluster benchmark:

```bash
cargo bench -p graftfs-proto --bench proto_bench
cargo bench -p graftfs-chunk --bench chunk_bench
cargo bench -p graftfs-meta --bench meta_bench
cargo bench -p graftfs-cluster --bench cluster_bench
```

### Baseline Results (Apple Silicon macOS, Release Profile)

**Microbenchmarks (Criterion)**

| Benchmark | Mean Time | Throughput |
| :--- | :--- | :--- |
| `graftfs_proto/lz4_compress_64k_compressible` | 53.3 µs | 1.14 GiB/s |
| `graftfs_proto/lz4_decompress_64k` | 35.4 µs | 1.72 GiB/s |
| `graftfs_proto/lz4_adaptive_64k_random` | 79.5 µs | 786.6 MiB/s |
| `wire_frame_header_roundtrip` | 16.5 ns | — |
| `graftfs_chunk_encode/encode_chunk_1mib_compressible` | 6.16 ms | 162.3 MiB/s |
| `graftfs_chunk_encode/encode_chunk_1mib_incompressible` | 8.26 ms | 121.0 MiB/s |
| `graftfs_chunk_disk_read/disk_chunk_read_full_1mib` | 5.55 ms | 180.3 MiB/s |
| `graftfs_chunk_subblock/disk_chunk_read_subblock_4k_from_4mib` | 24.7 µs | 158.3 MiB/s |
| `meta_put_inline_4k` | 13.5 µs | — |
| `meta_lookup_in_1000_files` | 504 ns | — |
| `meta_readdir_1000_entries` | 125.0 µs | — |
| `meta_cow_clone_chunked` (16 MiB) | 6.77 µs | — |
| `meta_snapshot_and_restore_500_files` | 171.6 µs | — |

**3-Node Cluster End-to-End (`cluster_bench`, Loopback TCP + `SharedWal` `sync_all` + `DiskChunkStore`)**

| Workload | Throughput / IOPS | p50 | p95 | p99 |
| :--- | :--- | :--- | :--- | :--- |
| `inline_write_4k_quorum` (`n=80`) | 37.0 ops/s | 25.40 ms | 32.11 ms | 159.21 ms |
| `linearizable_read_4k_uncached` (`n=300`) | 1,424.8 ops/s | 0.591 ms | 1.329 ms | 1.697 ms |
| `follower_read_4k_uncached` (`n=300`) | 2,203.9 ops/s | 0.440 ms | 0.621 ms | 0.814 ms |
| `chunked_write_16mib_3x_replicated` (`n=3`) | 95.82 MiB/s | 164.04 ms | 178.38 ms | 178.38 ms |
| `chunked_read_16mib_hedged` (`n=3`) | 851.35 MiB/s | 17.98 ms | 20.90 ms | 20.90 ms |
| `subblock_random_read_4k_in_16mib` (`n=100`) | 303.1 ops/s | 3.28 ms | 3.70 ms | 3.93 ms |
| `cow_clone_16mib_metadata_only` (`n=50`) | 43.9 ops/s | 22.84 ms | 33.58 ms | 34.63 ms |

