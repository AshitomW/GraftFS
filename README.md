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

### Benchmark Results (Apple Silicon macOS, Release Profile)

Key optimizations vs initial baseline: hardware-accelerated SHA-256 (`sha2`), 4 KiB entropy pre-check + zero-copy `Cow` in `compress_adaptive`, O(1) WAL write batching (`sync_data`) + Raft group commit, live `LeaseManager` heartbeat renewal, client shard-map caching, multi-connection TCP pooling, and 1-RTT `ResolveAndGetExtents` + parallel multi-chunk reads.

**Microbenchmarks (Criterion)**

| Benchmark | Mean Time | Throughput | vs Baseline |
| :--- | :--- | :--- | :--- |
| `graftfs_proto/lz4_compress_64k_compressible` | 55.1 µs | 1.11 GiB/s | ~parity |
| `graftfs_proto/lz4_decompress_64k` | 43.7 µs | 1.40 GiB/s | — |
| `graftfs_proto/lz4_adaptive_64k_random` | 4.72 µs | 12.94 GiB/s | **16.8x faster** (was 79.5 µs) |
| `wire_frame_header_roundtrip` | 19.0 ns | — | ~parity |
| `graftfs_chunk_encode/encode_chunk_1mib_compressible` | 4.21 ms | 237.3 MiB/s | **+46% thrpt** (was 162.3 MiB/s) |
| `graftfs_chunk_encode/encode_chunk_1mib_incompressible` | 3.81 ms | 262.7 MiB/s | **2.17x faster** (was 121.0 MiB/s) |
| `graftfs_chunk_disk_read/disk_chunk_read_full_1mib` | 3.48 ms | 287.6 MiB/s | **+60% thrpt** (was 180.3 MiB/s) |
| `graftfs_chunk_subblock/disk_chunk_read_subblock_4k_from_4mib` | 24.8 µs | 157.3 MiB/s | ~parity |
| `meta_put_inline_4k` | 12.9 µs | — | -17% mean |
| `meta_lookup_in_1000_files` | 511 ns | — | ~parity |
| `meta_readdir_1000_entries` | 128.0 µs | — | ~parity |
| `meta_cow_clone_chunked` (16 MiB) | 7.17 µs | — | ~parity |
| `meta_snapshot_and_restore_500_files` | 178.4 µs | — | ~parity |

**3-Node Cluster End-to-End (`cluster_bench`, Loopback TCP + `SharedWal` `sync_data` + `DiskChunkStore`)**

| Workload | Throughput / IOPS | p50 | p95 | p99 | vs Baseline |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `inline_write_4k_quorum` (`n=80`) | 72.8 ops/s | 13.22 ms | 18.45 ms | 18.92 ms | **2.0x IOPS, 8.4x lower p99** (was 37.0 ops/s) |
| `inline_write_4k_concurrent_32` (`n=320`) | 538.1 ops/s | 55.22 ms | 83.26 ms | 86.56 ms | **14.5x vs 1-writer baseline** (Raft group commit) |
| `linearizable_read_4k_uncached` (`n=300`) | 5,555.4 ops/s | 0.148 ms | 0.252 ms | 0.663 ms | **3.9x IOPS, 4.0x lower p50** (was 1,424.8 ops/s) |
| `follower_read_4k_uncached` (`n=300`) | 6,634.4 ops/s | 0.142 ms | 0.196 ms | 0.313 ms | **3.0x IOPS, 3.1x lower p50** (was 2,203.9 ops/s) |
| `chunked_write_16mib_3x_replicated` (`n=3`) | 174.27 MiB/s | 67.54 ms | 145.81 ms | 145.81 ms | **+82% thrpt, 2.4x lower p50** (was 95.82 MiB/s) |
| `chunked_read_16mib_hedged` (`n=3`) | 2,046.27 MiB/s | 7.87 ms | 8.82 ms | 8.82 ms | **2.4x faster** (was 851.35 MiB/s) |
| `subblock_random_read_4k_in_16mib` (`n=100`) | 395.7 ops/s | 2.49 ms | 2.66 ms | 3.51 ms | **+31% IOPS** (was 303.1 ops/s) |
| `subblock_random_read_4k_cached_meta` (`n=300`) | 419.4 ops/s | 2.36 ms | 2.51 ms | 2.77 ms | Warm metadata cache (`ttl=2s`) |
| `cow_clone_16mib_metadata_only` (`n=50`) | 96.0 ops/s | 10.29 ms | 16.16 ms | 19.11 ms | **2.2x IOPS** (was 43.9 ops/s) |

