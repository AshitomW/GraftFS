# GraftFS Benchmarks & Characterization Results

This document records measured benchmark results across all six GraftFS benchmark suites (`proto_bench`, `chunk_bench`, `meta_bench`, `cluster_bench`, `characterization_bench`, and `soak_bench`) alongside fault/durability verification coverage.

## Test Environment & Caveats

- **Machine**: Apple M1 (`arm64`), 8 GiB RAM, macOS
- **Toolchain**: `rustc 1.93.0 (254b59607 2026-01-19)`
- **Storage & Network Topology**:
  - Cluster and characterization benchmarks run 3 metadata nodes and 3 chunk nodes in-process on a single laptop over loopback TCP (`127.0.0.1`), backed by `DiskWal` and `DiskChunkStore` on the same local APFS SSD.
  - Because all logical shards in multi-group experiments share one physical SSD and one CPU socket, multi-shard `fsync`/WAL write contention reflects single-device saturation rather than independent host disks/NICs.
  - Large 16 MiB chunk cluster runs use `n=20` iterations and `cluster_bench` / `characterization_bench` latency percentiles reflect loopback execution (with synthetic `tc`-style RTT/jitter/loss injected in software by `net_sim` for topology experiments).

---

## 1. Protocol & Codec Microbenchmarks (`proto_bench`)

Measured with Criterion (`--warm-up-time 1 --measurement-time 2`):

| Benchmark | Mean Time | Throughput | Notes |
| :--- | ---: | ---: | :--- |
| `graftfs_proto/lz4_compress_64k_compressible` | 7.5891 µs | 8.0425 GiB/s | Stack hash table + skip-step + `u64` match scan |
| `graftfs_proto/lz4_decompress_64k` | 2.1505 µs | 28.382 GiB/s | Bounds-checked block decoder |
| `graftfs_proto/lz4_adaptive_64k_random` | 1.2295 µs | 49.643 GiB/s | Early incompressible fallback to `Raw` |
| `wire_frame_header_roundtrip` | 19.176 ns | — | Length-prefixed binary header + CRC |

Compared to the prior pre-optimization baseline on the same host, `lz4_compress_64k_compressible` improved by **-85.50%** (`+589.8%` throughput) and `lz4_adaptive_64k_random` improved by **-70.03%** (`+233.7%` throughput), while `lz4_decompress_64k` was **+28.43%** slower (`2.1505 µs`, 28.38 GiB/s) due to longer literal/match runs produced by the miss-skip encoder heuristic.

---

## 2. Chunk Container & Disk Store (`chunk_bench`)

Measured with Criterion (`--warm-up-time 1 --measurement-time 2`):

| Benchmark | Mean Time | Throughput | Change vs Prior Baseline |
| :--- | ---: | ---: | :--- |
| `graftfs_chunk_encode/encode_chunk_1mib_compressible` | 3.4437 ms | 290.39 MiB/s | -18.27% time (+22.36% thrpt) |
| `graftfs_chunk_encode/encode_chunk_1mib_incompressible` | 3.0816 ms | 324.51 MiB/s | -19.04% time (+23.52% thrpt) |
| `graftfs_chunk_disk_read/disk_chunk_read_full_1mib` | 3.6493 ms | 274.03 MiB/s | Within noise (`p = 0.23`) |
| `graftfs_chunk_subblock/disk_chunk_read_subblock_4k_from_4mib` | 20.500 µs | 190.55 MiB/s | -16.30% time (+19.47% thrpt) |

Sub-block reads benefit from cached container sub-block metadata (`meta_cache`) paired with positional `pread` (`FileExt::read_exact_at` on Unix), eliminating redundant header parsing and `lseek` syscalls.

---

## 3. Metadata State Machine (`meta_bench`)

Measured with Criterion (`--warm-up-time 1 --measurement-time 2`):

| Benchmark | Mean Time | Change vs Prior Baseline | Notes |
| :--- | ---: | ---: | :--- |
| `meta_put_inline_4k` | 486.63 ns | -96.34% | Typed `BTreeMap` keyspace + binary `PutInline` |
| `meta_lookup_in_1000_files` | 91.511 ns | -82.23% | Direct structured dentry/inode lookup |
| `meta_readdir_1000_entries` | 23.600 µs | -79.73% | Direct range scan without per-entry JSON decode |
| `meta_cow_clone_chunked` | 587.90 ns | -92.14% | In-place extent cloning + chunk refcount update |
| `meta_snapshot_and_restore_500_files` | 136.48 µs | -21.25% | Binary CRC32 snapshot (`GM` v2) encode/decode |

---

## 4. End-to-End 3-Node Cluster (`cluster_bench`)

Configuration: 3 metadata nodes (`DiskWal`) + 3 chunk nodes (`DiskChunkStore`) over loopback TCP:

| Operation | Samples (`n`) | Ops/s | Throughput | p50 | p95 | p99 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `inline_write_4k_quorum` | 80 | 84.8 | 0.33 MiB/s | 11.931 ms | 16.419 ms | 18.053 ms |
| `inline_write_4k_concurrent_32` | 320 | 645.6 | 2.52 MiB/s | 48.812 ms | 70.722 ms | 72.535 ms |
| `linearizable_read_4k_uncached` | 300 | 10,190.1 | 39.81 MiB/s | 0.097 ms | 0.136 ms | 0.183 ms |
| `follower_read_4k_uncached` | 300 | 17,260.0 | 67.42 MiB/s | 0.055 ms | 0.070 ms | 0.076 ms |
| `chunked_write_16mib_3x_replicated` | 20 | 9.2 | 147.73 MiB/s | 101.074 ms | 174.948 ms | 174.948 ms |
| `chunked_read_16mib_hedged` | 20 | 168.1 | 2,689.52 MiB/s | 5.862 ms | 9.309 ms | 9.309 ms |
| `subblock_random_read_4k_in_16mib` | 100 | 1,383.4 | 5.40 MiB/s | 0.663 ms | 1.517 ms | 1.993 ms |
| `subblock_random_read_4k_cached_meta` | 300 | 2,486.4 | 9.71 MiB/s | 0.332 ms | 0.780 ms | 1.335 ms |
| `cow_clone_16mib_metadata_only` | 50 | 98.4 | 0.00 MiB/s | 10.849 ms | 13.935 ms | 14.945 ms |

---

## 5. Characterization Suite (`characterization_bench`)

Process RSS at benchmark start: **2.6 MiB**.

### Experiment 1: Raft Group Commit Scalability (4 KiB Inline Quorum Writes)

| Concurrent Writers | Samples (`n`) | Ops/s | Throughput | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 40 | 63.1 | 0.25 MiB/s | 13.870 ms | 28.109 ms | 79.647 ms |
| 8 | 160 | 207.9 | 0.81 MiB/s | 34.277 ms | 58.741 ms | 80.636 ms |
| 32 | 320 | 594.7 | 2.32 MiB/s | 45.822 ms | 80.636 ms | 81.064 ms |
| 64 | 384 | 1,207.2 | 4.72 MiB/s | 46.920 ms | 93.728 ms | 94.334 ms |
| 128 | 512 | 1,783.3 | 6.97 MiB/s | 44.438 ms | 135.807 ms | 136.974 ms |

Scaling from 1 to 128 concurrent writers yields a **28.3x** aggregate write throughput increase (`63.1 -> 1,783.3 ops/s`) via Raft batching/group commit while p50 latency remains under 47 ms.

### Experiment 2: Graft Multi-Group vs. Conventional Single-Group Raft (32 Concurrent Clients)

| Configuration | Samples (`n`) | Ops/s | Throughput | p50 | p95 | p99 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `baseline_single_raft_1g_writes_32c` | 320 | 919.4 | 0.90 MiB/s | 30.823 ms | 58.531 ms | 58.683 ms |
| `baseline_single_raft_1g_reads_32c` | 960 | 62,506.6 | 61.04 MiB/s | 0.456 ms | 0.757 ms | 1.430 ms |
| `graft_sharded_16g_writes_32c` | 320 | 607.3 | 0.59 MiB/s | 47.583 ms | 75.303 ms | 80.682 ms |
| `graft_sharded_16g_reads_32c` | 960 | 46,417.1 | 45.33 MiB/s | 0.591 ms | 1.196 ms | 2.536 ms |
| `graft_sharded_64g_writes_32c` | 320 | 664.1 | 0.65 MiB/s | 37.900 ms | 95.993 ms | 103.452 ms |
| `graft_sharded_64g_reads_32c` | 960 | 39,301.3 | 38.38 MiB/s | 0.690 ms | 1.498 ms | 3.665 ms |

Relative ratios on a single shared laptop SSD/CPU: 16-shard `write=0.66x / read=0.74x`; 64-shard `write=0.72x / read=0.63x`. On a single local SSD where all shard WALs serialize against the same APFS storage queue, a single Raft group batches all 32 writers into fewer `fsync` calls, whereas sharded groups dispatch independent per-group WAL appends and cross-group routing. Multi-group Raft distributes write load when shards reside across distinct hosts/disks rather than one shared laptop drive.

### Experiment 3: 10,000 Logical Shards Partitioning & Quiescence Scalability

| Metric | Measured Value |
| :--- | :--- |
| Registration time for 10,000 shards (3 nodes) | 128.98 ms |
| Total / quiescent shards | 10,000 total / 9,984 quiescent (16 active) |
| Average multi-group tick duration (`tick_avg`) | 29.1 µs |
| Memory footprint (`RSS`) across 3 in-process nodes | 114.3 MiB (+97.9 MiB delta) |
| `10k_shards_active16_writes` (`n=160`) | 234.5 ops/s, p50=60.207 ms, p95=88.016 ms, p99=101.376 ms |

### Experiment 4: 1,000 Active Tenants & Noisy-Neighbor Isolation (10 Hot vs. 990 Quiet Tenants)

| Configuration | Samples (`n`) | Ops/s | p50 | p95 | p99 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `quiet_tenant_under_single_raft_1g` | 200 | 25.8 | 34.011 ms | 68.615 ms | 136.683 ms |
| `quiet_tenant_under_graft_64g` | 200 | 16.9 | 57.883 ms | 86.526 ms | 95.611 ms |

Under hot-tenant saturation across 10 busy tenants, 64-group sharding reduced quiet-tenant p99 tail latency by **30.0%** (`136.683 ms -> 95.611 ms`) while sharing one local disk for WAL persistence.

### Experiment 5: Real-TCP Network Topology Sensitivity (`net_sim` Injection)

| Topology & Operation | Samples (`n`) | Ops/s | Throughput | p50 | p95 | p99 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `same_az_0ms_write_4k` | 30 | 87.7 | 0.34 MiB/s | 11.220 ms | 16.577 ms | 16.669 ms |
| `same_az_0ms_lin_read_4k` | 60 | 8,826.1 | 34.48 MiB/s | 0.104 ms | 0.169 ms | 0.207 ms |
| `same_az_0ms_fol_read_4k` | 60 | 5,388.0 | 21.05 MiB/s | 0.182 ms | 0.255 ms | 0.556 ms |
| `multi_az_2ms_1ms_jitter_write_4k` | 30 | 59.0 | 0.23 MiB/s | 16.940 ms | 19.771 ms | 23.605 ms |
| `multi_az_2ms_1ms_jitter_lin_read_4k` | 60 | 5,076.5 | 19.83 MiB/s | 0.173 ms | 0.361 ms | 1.890 ms |
| `multi_az_2ms_1ms_jitter_fol_read_4k` | 60 | 5,663.6 | 22.12 MiB/s | 0.178 ms | 0.227 ms | 0.377 ms |
| `multi_region_0_20_45ms_write_4k` | 30 | 17.8 | 0.07 MiB/s | 56.556 ms | 59.661 ms | 59.911 ms |
| `multi_region_0_20_45ms_lin_read_4k` | 60 | 8,513.1 | 33.25 MiB/s | 0.110 ms | 0.173 ms | 0.250 ms |
| `multi_region_0_20_45ms_fol_read_4k` | 60 | 5,403.6 | 21.11 MiB/s | 0.176 ms | 0.224 ms | 0.280 ms |
| `degraded_wan_20ms_2pct_loss_write_4k` | 30 | 18.1 | 0.07 MiB/s | 54.915 ms | 60.617 ms | 62.335 ms |
| `degraded_wan_20ms_2pct_loss_lin_read_4k` | 60 | 4,716.9 | 18.43 MiB/s | 0.160 ms | 0.387 ms | 2.259 ms |
| `degraded_wan_20ms_2pct_loss_fol_read_4k` | 60 | 6,897.3 | 26.94 MiB/s | 0.132 ms | 0.249 ms | 0.348 ms |

### Experiment 6: Slow-Leader Gray-Failure Injection & Health Step-Down

| Phase | Samples (`n`) | Ops/s | Throughput | p50 | p95 | p99 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `slow_leader_pre_stall` | 20 | 96.4 | 0.38 MiB/s | 10.892 ms | 12.980 ms | 12.980 ms |
| `slow_leader_during_70ms_stall` | 12 | 10.6 | 0.04 MiB/s | 82.147 ms | 162.948 ms | 162.948 ms |
| `slow_leader_post_transfer` | 20 | 99.5 | 0.39 MiB/s | 10.027 ms | 18.815 ms | 18.815 ms |

Health-triggered leadership transfer (`old_leader=1 -> new_leader=Some(2)`) completed in **1.137 s**, restoring write throughput to **99.5 ops/s**.

### Experiment 7: Snapshot Compaction Under Heavy Writes & Follower Loss

- Workload: `snapshot_100_heavy_writes_with_loss` (`n=320`)
- Throughput & Latency: **389.6 ops/s** (0.76 MiB/s), `p50=38.798 ms`, `p95=61.596 ms`, `p99=66.098 ms`
- Result: **320 / 320 (100%)** acknowledged writes verified intact across snapshot compaction and follower loss.

---

## 6. Mixed-Workload Sustained Soak (`soak_bench`)

30-second continuous mixed workload (`GRAFTFS_SOAK_SECS=30`) exercising concurrent writes, reads, deletes, Raft snapshots/WAL compaction, and live follower restart:

| Elapsed | Total Ops | Window Ops/s | Window p99 | WAL Size | Process RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 5.0 s | 549 | 109.8/s | 201.66 ms | 3,534 KiB | 18.3 MiB |
| 10.1 s | 1,085 | 106.1/s | 184.95 ms | 6,282 KiB | 23.6 MiB |
| 15.1 s | 1,662 | 113.7/s | 151.79 ms | 8,922 KiB | 23.9 MiB |
| 20.5 s *(post follower-1 restart)* | 2,416 | 141.4/s | 137.27 ms | 12,229 KiB | 24.1 MiB |
| 25.6 s | 3,085 | 131.3/s | 137.41 ms | 14,959 KiB | 24.4 MiB |
| 30.6 s | 3,781 | 136.9/s | 137.86 ms | 17,908 KiB | 24.7 MiB |

- **Final verification**: **3,806 operations completed**, **169 surviving keys verified 100% intact**, final RSS **27.0 MiB**.

---

## Fault & Durability Test Suite Coverage (`fault_durability_tests`)

In addition to throughput/latency benchmarks, the workspace test suite (`cargo test -p graftfs-cluster --test fault_durability_tests`) explicitly verifies:

1. `test_crash_durability_leader_kill_and_wal_recovery` — Abrupt leader shutdown during writes, new leader election, and restarted node WAL catch-up with zero lost acknowledged writes.
2. `test_replica_loss_during_chunked_writes` — Chunk node termination mid-stream, read availability from remaining replicas, and background re-replication.
3. `test_network_partition_and_asymmetric_packet_loss` — Partition isolation and asymmetric TCP packet loss with continuity after healing.
4. `test_slow_leader_gray_failure_step_down` — Synthetic disk/network stall triggering Graft health step-down.
5. `test_snapshot_under_heavy_concurrent_writes_and_recovery` — Snapshot emission and follower state recovery while concurrent mutations remain in flight.

---

## Reproducing the Benchmarks

Criterion microbenchmarks support `-p` crate filters and standard `--warm-up-time` / `--measurement-time` flags; cluster/characterization/soak harnesses run standalone binaries:

```bash
# Microbenchmarks
cargo bench -p graftfs-proto --bench proto_bench -- --measurement-time 2 --warm-up-time 1
cargo bench -p graftfs-chunk --bench chunk_bench -- --measurement-time 2 --warm-up-time 1
cargo bench -p graftfs-meta  --bench meta_bench  -- --measurement-time 2 --warm-up-time 1

# Cluster, characterization, and soak benchmarks (run sequentially)
cargo bench -p graftfs-cluster --bench cluster_bench
cargo bench -p graftfs-cluster --bench characterization_bench
GRAFTFS_SOAK_SECS=30 cargo bench -p graftfs-cluster --bench soak_bench

# Multi-hour soak run (e.g., 4 hours)
GRAFTFS_SOAK_SECS=14400 cargo bench -p graftfs-cluster --bench soak_bench
```

