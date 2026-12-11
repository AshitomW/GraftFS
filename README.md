# GraftFS

GraftFS is a distributed file system built on top of the [Graft](https://github.com/AshitomW/graft) consensus engine. It separates strongly consistent POSIX-style metadata coordination from content-addressed chunk storage, supporting inline small files, striped multi-chunk files, sub-block range reads, copy-on-write (CoW) clones, immutable directory snapshots, and cross-shard atomic renames.

## Consensus Dependency: Graft

All metadata state replication, multi-group sharding, read linearization, and node health tracking in GraftFS are powered by **Graft** ([github.com/AshitomW/graft](https://github.com/AshitomW/graft)). Specifically, GraftFS builds directly on the following Graft workspace crates:

- `graft-core` — Core Raft consensus state machine, pre-vote, check-quorum, log entries, and flexible quorum models.
- `graft-node` — Segmented shared WAL (`SharedWal`) with dedicated off-thread group-committing WAL worker, parallel-append replication, snapshot persistence, batched binary/JSON TCP transport, lock-free lease reads / fast inline proposals (`GraftReadHandle`), and leader transfer runtime (`GraftServer`).
- `graft-multigroup` — Logical Raft shard multiplexing, shared group-tick scheduling, quiescence tracking, and range descriptors (`GroupId`, `RangeDescriptor`).
- `graft-reads` — Quorum `ReadIndex` linearization and lease/follower-read routing (`ReadMode`).
- `graft-health` — Gray-failure detection, health scoring, and degraded leader step-down policies.
- `graft-storage` & `graft-blob` — Persistent WAL/snapshot storage primitives and out-of-band large payload transfer.

By inheriting Graft's multi-group engine, GraftFS partitions directory trees and inodes across independent logical Raft shards while running shared heartbeats, disk WAL batching, and health-aware leadership management inside a single server process per metadata node.

## Architecture

### Dual-Path Data & Metadata Layout

1. **Metadata Cluster (`graftfs-meta`, `graftfs-cluster`)**
   - Each metadata shard runs `FsMetadataStateMachine` inside a Graft Raft group.
   - `MetaKeySpace` maintains in-memory `BTreeMap` indices for inodes, directory entries (`dentries`), file extents, chunk reference descriptors, and 2PC rename transactions, paired with CRC32-protected binary state snapshots (`GM` v2 format) and binary/JSON Raft command codecs.
   - **Inline files** ($\le 64\text{ KiB}$ via `INLINE_THRESHOLD`) are stored directly in replicated metadata state via `PutInline`, avoiding extra chunk-server round trips.
   - **Chunked files** ($> 64\text{ KiB}$) are striped across fixed-size immutable chunks (`DEFAULT_CHUNK_SIZE`) with generation fencing (`expected_gen`) on `CommitExtents`.
   - **Directory snapshots & CoW clones** (`CowClone`, `SnapshotDir`) clone extent references and increment chunk reference counts in $O(1)$ metadata operations without copying underlying chunk payloads.
   - **Cross-shard atomic renames** use a persistent prepare/commit/abort two-phase coordinator (`PrepareRenameTxn` / `CommitRenameTxn`) across source and destination metadata shards.

2. **Content-Addressed Chunk Plane (`graftfs-chunk`, `graftfs-proto`)**
   - `DiskChunkStore` persists immutable content-addressed chunks addressed by SHA-256 `ChunkDigest` inside fixed-format container files split into 64 KiB sub-blocks (`SUBBLOCK_SIZE`).
   - Each sub-block carries an independent CRC32 checksum and supports **adaptive LZ4 compression** (`StorageCodec::Lz4` vs `StorageCodec::Raw` when data does not shrink).
   - Range reads parse the sub-block directory once (cached in a 4,096-entry container metadata cache) and issue targeted positional reads (`pread` on Unix) for only the overlapping sub-blocks, verifying per-sub-block CRCs.
   - Wire RPCs use binary length-prefixed framing with header/body CRC validation and vectored writes (`writev`).

3. **Placement, Scrubbing & Garbage Collection (`ClusterCoordinator`)**
   - Failure-domain-aware placement selects distinct racks/zones weighted by node health score and free capacity (`ClusterCoordinator`).
   - Background loops perform replica health verification, automatic chunk re-replication from surviving replicas on bitrot or node loss, and two-phase epoch-fenced chunk deletion (`delete_if_epoch`).

4. **Client SDK (`graftfs-client`)**
   - Configurable `GraftFsClient` builder supporting quorum linearizable reads and follower reads (`ReadMode`), parallel chunk uploads/downloads bounded by `max_parallel_chunks`, hedged secondary replica reads after `hedge_delay`, and TTL-bounded dentry/inode/extent caching with `ResolveAndGetExtents` fast paths.

## Workspace Crate Layout

| Crate | Purpose |
| :--- | :--- |
| `graftfs-proto` | Wire protocol framing, base64 adapters, adaptive LZ4 block codec, CRC32 framing, metadata RPC & chunk types |
| `graftfs-meta` | Metadata keyspace, Raft state machine, extent/refcount tracking, CoW clone/snapshot, binary snapshots |
| `graftfs-chunk` | Sub-block container format, positional disk I/O (`DiskChunkStore`), metadata cache, `ChunkServer` TCP RPC |
| `graftfs-client` | Async `GraftFsClient`, metadata/extent TTL cache, parallel chunk striping, hedged sub-block reads |
| `graftfs-cluster` | `MetaRpcServer`, Graft multi-group wiring, failure-domain placement, background repair & GC coordinator |
| `graftfs-cli` | `graftfs` CLI / standalone `meta-node` & `chunk-node` daemons, local `dev-cluster`, and `graftfs-bench` |
| `graftfs-sim` | Deterministic simulation harness and reference oracle chaos tests |

All workspace crates enforce `#![forbid(unsafe_code)]`, `clippy::unwrap_used = "deny"`, `clippy::expect_used = "deny"`, and `clippy::panic = "deny"`.

## Building & Testing

GraftFS pulls its [`graft`](https://github.com/AshitomW/graft) dependency directly via Git (pinned to a verified revision in `Cargo.toml`), so a standalone clone builds and runs tests directly without a sibling checkout:

```bash
git clone https://github.com/AshitomW/GraftFS.git
cd GraftFS

# Format, lint, and run all unit, integration, fault-durability, and chaos tests
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

When co-developing changes across a local `../graft` checkout, override the Git dependency using a `[patch."https://github.com/AshitomW/graft.git"]` block (documented in `Cargo.toml` or `.cargo/config.toml`).

### Fault, Durability & Chaos Verification

- `graftfs-sim/tests/sim_chaos_tests.rs`: Randomized operation sequences checked against an in-memory reference oracle (`test_deterministic_chaos_client_vs_reference_oracle`).
- `graftfs-cluster/tests/fault_durability_tests.rs`:
  - `test_crash_durability_leader_kill_and_wal_recovery` — Verifies acknowledged writes survive abrupt leader termination, re-election, and WAL recovery.
  - `test_replica_loss_during_chunked_writes` — Exercises chunk replica failure mid-write, degraded reads, and coordinator healing.
  - `test_network_partition_and_asymmetric_packet_loss` — Injects network partitions and packet loss across TCP links via `net_sim`.
  - `test_slow_leader_gray_failure_step_down` — Validates Graft health-triggered leadership transfer under synthetic slow-leader stalls.
  - `test_snapshot_under_heavy_concurrent_writes_and_recovery` — Verifies Raft snapshots, WAL compaction, and state recovery under concurrent write load.

## CLI Usage

Launch a local 3-metadata-node + 3-chunk-node development cluster in one terminal:

```bash
cargo run -p graftfs-cli -- dev-cluster
```

Then run filesystem commands against the cluster (by default `--meta 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103`):

```bash
graftfs mkdir /projects/demo
graftfs put ./local.bin /projects/demo/data.bin
graftfs stat /projects/demo/data.bin
graftfs ls /projects/demo
graftfs clone /projects/demo/data.bin /projects/demo/data.clone.bin
graftfs snap /projects/demo /projects/demo_snap
graftfs get /projects/demo/data.clone.bin ./downloaded.bin
graftfs mv /projects/demo/data.bin /projects/demo/data_v2.bin
graftfs rm /projects/demo/data.clone.bin
```

### Multi-Host Daemons & Deployment

For distributed multi-node setups across separate processes or physical hosts, `graftfs` provides standalone daemon subcommands alongside container and SSH automation under [`deploy/`](deploy/):

- `graftfs chunk-node --id <ID> --listen <ADDR> --data-dir <DIR>`
- `graftfs meta-node --id <ID> --raft-addr <ADDR> --rpc-addr <ADDR> --peers <ID=ADDR,...> --data-dir <DIR> --shards <N> [--chunk-nodes <...>] [--coordinator]`
- `graftfs-bench` — Remote benchmark driver (`sharded-scale`, `chunk-transfer`, `soak`, `crash-cycle`) supporting per-tenant throughput metrics, telemetry capture, and `--json-out` reports.
- [`deploy/Dockerfile`](deploy/Dockerfile), [`deploy/docker-compose.yml`](deploy/docker-compose.yml), and [`deploy/run_multihost_matrix.sh`](deploy/run_multihost_matrix.sh) — Multi-container definition and automated `1 / 4 / 16 / 64` shard comparison script for 3 independent hosts.

## Benchmarks

Detailed methodology, environment caveats, Graft vs. single-group Raft comparisons, and full measurement tables across all six benchmark suites are documented separately in **[BENCHMARKS.md](BENCHMARKS.md)**.

## Testing & Performance Disclaimer

All tests, fault simulations, and benchmarks reported in this repository were executed on a single local machine (`arm64` laptop, 8 GiB RAM) using loopback TCP (`127.0.0.1`), shared CPU/SSD resources, and software-injected network faults (`net_sim`). Actual throughput, latency, resource utilization, and multi-group scaling on an independent multi-host distributed cluster will vary depending on physical network conditions, independent storage hardware, node placement, and workload characteristics. To benchmark across independent machines, use `graftfs meta-node` / `chunk-node` with `graftfs-bench` and [`deploy/run_multihost_matrix.sh`](deploy/run_multihost_matrix.sh).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for full license text.
