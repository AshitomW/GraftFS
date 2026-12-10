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

## Benchmarks, Characterization & Fault Verification

Run all Criterion microbenchmarks, the 3-node cluster suite, the 7-experiment Graft-vs-Raft characterization suite, and the configurable-duration soak harness:

```bash
cargo bench -p graftfs-proto --bench proto_bench
cargo bench -p graftfs-chunk --bench chunk_bench
cargo bench -p graftfs-meta --bench meta_bench
cargo bench -p graftfs-cluster --bench cluster_bench
cargo bench -p graftfs-cluster --bench characterization_bench
GRAFTFS_SOAK_SECS=30 cargo bench -p graftfs-cluster --bench soak_bench
# Multi-hour durability soak (e.g., 4 hours):
# GRAFTFS_SOAK_SECS=14400 cargo bench -p graftfs-cluster --bench soak_bench
```

### Benchmark Results (Apple Silicon macOS, Release Profile)

Key optimizations vs initial baseline: hardware-accelerated SHA-256 (`sha2`), 4 KiB entropy pre-check + zero-copy `Cow` in `compress_adaptive`, safe `extend_from_within` LZ4 match copying, O(1) WAL write batching (`sync_data`) + Raft group commit, O(active) multi-group quiescence, live `LeaseManager` heartbeat renewal, per-group leader & shard-map caching, multi-connection TCP pooling, and 1-RTT `ResolveAndGetExtents` + parallel multi-chunk reads.

**Microbenchmarks (Criterion)**

| Benchmark | Mean Time | Throughput | vs Baseline |
| :--- | :--- | :--- | :--- |
| `graftfs_proto/lz4_compress_64k_compressible` | 52.2 µs | 1.17 GiB/s | ~parity |
| `graftfs_proto/lz4_decompress_64k` | 1.77 µs | 34.52 GiB/s | **20x faster** (was 35.4 µs) |
| `graftfs_proto/lz4_adaptive_64k_random` | 4.12 µs | 14.81 GiB/s | **19.3x faster** (was 79.5 µs) |
| `wire_frame_header_roundtrip` | 16.2 ns | — | ~parity |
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
| `inline_write_4k_quorum` (`n=80`) | 77.1 ops/s | 12.89 ms | 18.03 ms | 18.93 ms | **2.1x IOPS, 8.4x lower p99** (was 37.0 ops/s) |
| `inline_write_4k_concurrent_32` (`n=320`) | 533.3 ops/s | 55.27 ms | 98.67 ms | 108.98 ms | **14.4x vs 1-writer baseline** (Raft group commit) |
| `linearizable_read_4k_uncached` (`n=300`) | 5,979.4 ops/s | 0.159 ms | 0.221 ms | 0.624 ms | **4.2x IOPS, 3.7x lower p50** (was 1,424.8 ops/s) |
| `follower_read_4k_uncached` (`n=300`) | 6,402.0 ops/s | 0.136 ms | 0.146 ms | 0.153 ms | **2.9x IOPS, 3.2x lower p50** (was 2,203.9 ops/s) |
| `chunked_write_16mib_3x_replicated` (`n=20`) | 158.14 MiB/s | 102.17 ms | 123.12 ms | 123.12 ms | **+65% thrpt** (`n=20` non-deduped, was 95.82 MiB/s) |
| `chunked_read_16mib_hedged` (`n=20`) | 3,105.10 MiB/s | 4.90 ms | 6.97 ms | 6.97 ms | **3.6x faster (3.03 GiB/s)** (was 851.35 MiB/s) |
| `subblock_random_read_4k_in_16mib` (`n=100`) | 3,436.5 ops/s | 0.280 ms | 0.351 ms | 0.510 ms | **11.3x IOPS** (was 303.1 ops/s) |
| `subblock_random_read_4k_cached_meta` (`n=300`) | 5,636.7 ops/s | 0.176 ms | 0.189 ms | 0.205 ms | Warm metadata cache (`ttl=2s`) |
| `cow_clone_16mib_metadata_only` (`n=50`) | 99.0 ops/s | 10.21 ms | 13.23 ms | 16.51 ms | **2.3x IOPS** (was 43.9 ops/s) |

### Characterization Suite (`characterization_bench`)

1. **Group Commit Scalability (`1 -> 128` Concurrent 4 KiB Quorum Writers)**:
   - `1` writer (`n=40`): **79.3 ops/s** (p50=12.06 ms, p99=16.85 ms)
   - `8` writers (`n=160`): **191.4 ops/s** (p50=40.43 ms, p99=81.02 ms)
   - `32` writers (`n=320`): **608.5 ops/s** (p50=43.42 ms, p99=93.00 ms)
   - `64` writers (`n=384`): **740.1 ops/s** (p50=84.48 ms, p99=109.55 ms) — **9.3x** single-writer peak
   - `128` writers (`n=512`): **472.2 ops/s** (p50=190.47 ms, p99=667.94 ms)
2. **Graft Multi-Group vs. Single-Raft Baseline (32 Concurrent Clients, Same `SharedWal` & TCP Stack)**:
   - `Single-Raft (1 group)`: **793.4 ops/s** writes (p50=37.03 ms), **41,889 ops/s** linearizable reads (p50=0.71 ms)
   - `Graft 16-Shard` / `Graft 64-Shard`: **524.5 / 572.3 ops/s** writes, **36,132 / 39,036 ops/s** reads
   - *Key finding*: When all 3 nodes share a single laptop NVMe drive, 1-group Raft amortizes all 32 writers into a single `fdatasync` per batch, whereas balancing 16–64 shard leaders across 3 co-located nodes splits batching across 3 concurrent WALs hitting the same SSD (and in noisy-neighbor Exp 4, 16 KiB hot writes still contend on the single host disk: `14.1 ops/s` single-raft vs `12.1 ops/s` 64-shard). Separating physical nodes onto independent NVMe devices removes this shared-SSD bottleneck.
3. **10,000 Logical Shards & O(active) Quiescence**:
   - Registered **10,000 consensus groups across 3 nodes in 121.07 ms** (`total=10000`, `quiescent=9984`).
   - Mean `process_tick()` latency with 10,000 resident shards: **22.9 µs/tick**; RSS footprint increase: **+73.1 MiB across 3 in-process nodes (~2.4 KiB/shard/node)**; active-16 shard writes: **242.6 ops/s**.
4. **Real-TCP Network Topology Sensitivity** (`NetworkFaultConfig` in-flight propagation model):
   - `Same-AZ (0ms)`: **76.7 ops/s** write (p50=12.97 ms), **2,224 ops/s** lin-read, **2,952 ops/s** follower-read
   - `Multi-AZ (2ms ± 1ms)`: **54.3 ops/s** write (p50=18.59 ms), **2,108 ops/s** lin-read, **3,163 ops/s** follower-read
   - `Multi-Region (0ms / 20ms / 45ms asymmetric ± 3ms)`: **16.6 ops/s** write (p50=60.58 ms), **2,080 ops/s** lin-read, **3,090 ops/s** follower-read
   - `Degraded WAN (20ms ± 5ms, 2% packet loss)`: **17.0 ops/s** write (p50=58.47 ms), **2,039 ops/s** lin-read, **3,126 ops/s** follower-read
5. **Slow-Leader Gray Failure & Snapshots Under Concurrent Faults**:
   - Injecting a **70 ms** WAL stall on the leader degraded writes from `12.91 ms` p50 to `85.43 ms` p50 (`10.3 ops/s`); `HealthMonitor` triggered automatic leadership transfer (`node 1 -> node 2`) in **1.17 s**, restoring **79.3 ops/s (`13.01 ms` p50)**.
   - Running 16 concurrent writers (`snapshot_interval = 100`) while killing a follower mid-workload sustained **355.9 ops/s** (`n=320`) with **100% (320/320)** acknowledged writes verified intact.

### Durability, Fault Injection & Soak Verification

- **`fault_durability_tests` (5/5 passing, real TCP + disk WAL/chunks)**:
  1. `test_crash_durability_leader_kill_and_wal_recovery`: hard-kills active leader mid-workload, continues committing under 2-node quorum, cold-restarts dead leader on same WAL/ports, verifies 100% of acknowledged inline & chunked files intact.
  2. `test_network_partition_and_asymmetric_packet_loss`: partitions leader via `blocked_peers`, verifies automatic quorum failover + partition heal convergence, then sustains 5% packet loss + WAN jitter with zero data loss.
  3. `test_slow_leader_gray_failure_step_down`: injects 70 ms fsync delay and verifies automatic health-gossip step-down to healthy peer.
  4. `test_snapshot_under_heavy_concurrent_writes_and_recovery`: 16 concurrent writers triggering frequent snapshots + WAL compaction while a follower crashes and cold-recovers.
  5. `test_replica_loss_during_chunked_writes`: kills 1 chunk node + 1 metadata follower during chunked writes and verifies coordinator self-healing re-replication + bit-for-bit integrity.
- **30-second Mixed-Workload Soak (`soak_bench`)**: executed **3,876 ops** (`111–146 ops/s`) across inline writes, 128 KiB chunked overwrites, deletes, linearizable reads, periodic snapshots (`interval=150`), and a mid-run follower crash/restart; **174/174** surviving keys verified 100% bit-for-bit intact (`RSS=247.0 MiB`).

