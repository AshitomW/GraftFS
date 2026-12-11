#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graft_core::{NodeId, QuorumModel, RaftConfig, Role};
use graft_node::GraftServer;
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_client::{ClientBuilder, GraftFsClient, TcpChunkTransport, TcpMetaTransport};
use graftfs_cluster::MetaRpcServer;
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{ChunkNodeInfo, ReadMode};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinSet;

struct BenchCluster {
    _tmp: tempfile::TempDir,
    meta_servers: Vec<MetaRpcServer>,
    meta_addrs: Vec<(NodeId, SocketAddr)>,
    chunk_servers: Vec<ChunkServer>,
}

impl BenchCluster {
    async fn start() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mut raft_listeners = Vec::new();
        let mut raft_addrs = HashMap::new();
        let mut rpc_listeners = Vec::new();

        for id in 1..=3u64 {
            let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
            raft_addrs.insert(id, rl.local_addr().unwrap());
            raft_listeners.push((id, rl));
            rpc_listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }

        let shared_nodes = Arc::new(RwLock::new(Vec::new()));
        let mut chunk_servers = Vec::new();
        let mut chunk_infos = Vec::new();

        for i in 0..3u64 {
            let cid = 101 + i;
            let store =
                Arc::new(DiskChunkStore::open(tmp.path().join(format!("chunk-{cid}"))).unwrap());
            let cs = ChunkServer::bind(cid, "127.0.0.1:0".parse().unwrap(), store)
                .await
                .unwrap();
            chunk_infos.push(ChunkNodeInfo {
                node_id: cid,
                addr: cs.local_addr(),
                rack: format!("rack-{i}"),
                zone: format!("zone-{i}"),
                free_bytes: 20 * 1024 * 1024 * 1024,
                health_score: 1.0,
                last_seen_ms: 0,
            });
            chunk_servers.push(cs);
        }
        *shared_nodes.write() = chunk_infos;

        let mut meta_servers = Vec::new();
        let mut meta_addrs = Vec::new();
        for ((id, rl), rpcl) in raft_listeners.into_iter().zip(rpc_listeners.into_iter()) {
            let cfg = RaftConfig {
                id,
                peers: vec![1, 2, 3],
                learners: Vec::new(),
                witnesses: HashSet::new(),
                quorum_model: QuorumModel::Majority,
                election_tick: 5,
                heartbeat_tick: 1,
                pre_vote_enabled: true,
                check_quorum: true,
            };
            let graft = GraftServer::start_with_state_machine(
                cfg,
                tmp.path().join(format!("meta-wal-{id}")),
                rl,
                raft_addrs.clone(),
                |_| Box::new(FsMetadataStateMachine::new()),
            )
            .unwrap();
            let rpc = MetaRpcServer::from_listener(rpcl, graft, shared_nodes.clone()).unwrap();
            meta_addrs.push((id, rpc.local_addr()));
            meta_servers.push(rpc);
        }

        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let mut elected = false;
            for ms in &meta_servers {
                if ms.graft_server().lock().await.group_role(1) == Some(Role::Leader) {
                    elected = true;
                    break;
                }
            }
            if elected {
                break;
            }
        }

        Self {
            _tmp: tmp,
            meta_servers,
            meta_addrs,
            chunk_servers,
        }
    }

    fn client(
        &self,
        read_mode: ReadMode,
        cache_ttl: Duration,
    ) -> GraftFsClient<TcpMetaTransport, TcpChunkTransport> {
        let meta = Arc::new(TcpMetaTransport::new(self.meta_addrs.clone()));
        let chunk = Arc::new(TcpChunkTransport::new());
        ClientBuilder::new()
            .replication_factor(3)
            .read_mode(read_mode)
            .cache_ttl(cache_ttl)
            .build(meta, chunk)
    }

    async fn shutdown(self) {
        for ms in &self.meta_servers {
            ms.stop();
            ms.graft_server().lock().await.stop();
        }
        for cs in &self.chunk_servers {
            cs.stop();
        }
    }
}

fn report_stats(
    label: &str,
    latencies: &mut [Duration],
    total_wall: Duration,
    bytes_per_op: usize,
) {
    latencies.sort();
    let n = latencies.len();
    let p50 = latencies[n / 2];
    let p95 = latencies[((n * 95) / 100).min(n - 1)];
    let p99 = latencies[((n * 99) / 100).min(n - 1)];
    let ops_sec = n as f64 / total_wall.as_secs_f64();
    let mb_sec = (n * bytes_per_op) as f64 / (1024.0 * 1024.0) / total_wall.as_secs_f64();
    println!(
        "{label:<42} | n={n:<4} | {ops_sec:>8.1} ops/s | {mb_sec:>7.2} MiB/s | p50={:>7.3}ms p95={:>7.3}ms p99={:>7.3}ms",
        p50.as_secs_f64() * 1000.0,
        p95.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
    );
}

#[tokio::main]
async fn main() {
    let cluster = BenchCluster::start().await;
    let client = cluster.client(ReadMode::Linearizable, Duration::ZERO);
    client.mkdir("/bench").await.unwrap();

    // Warm up TCP connections & Raft lease.
    let small_4k = vec![0xABu8; 4096];
    client.write_file("/bench/warmup", &small_4k).await.unwrap();
    let _ = client.read_file("/bench/warmup").await.unwrap();

    println!(
        "\n=== GraftFS 3-Node Cluster Benchmark (Loopback TCP + Disk WAL + DiskChunkStore) ==="
    );

    // 1. Small inline writes (4 KiB x 80).
    let mut w_lats = Vec::with_capacity(80);
    let t0 = Instant::now();
    for i in 0..80 {
        let s = Instant::now();
        client
            .write_file(&format!("/bench/small_{i}"), &small_4k)
            .await
            .unwrap();
        w_lats.push(s.elapsed());
    }
    report_stats("inline_write_4k_quorum", &mut w_lats, t0.elapsed(), 4096);

    // 1b. Concurrent small inline writes (32 tasks x 10 = 320 quorum writes) exercising Raft group commit.
    let shared_client = Arc::new(cluster.client(ReadMode::Linearizable, Duration::ZERO));
    let mut conc_lats = Vec::with_capacity(320);
    let mut set = JoinSet::new();
    let t0 = Instant::now();
    for task_id in 0..32 {
        let c = shared_client.clone();
        let payload = small_4k.clone();
        set.spawn(async move {
            let mut local = Vec::with_capacity(10);
            for j in 0..10 {
                let s = Instant::now();
                c.write_file(&format!("/bench/conc_{task_id}_{j}"), &payload)
                    .await
                    .unwrap();
                local.push(s.elapsed());
            }
            local
        });
    }
    while let Some(res) = set.join_next().await {
        conc_lats.extend(res.unwrap());
    }
    report_stats(
        "inline_write_4k_concurrent_32",
        &mut conc_lats,
        t0.elapsed(),
        4096,
    );

    // 2. Linearizable uncached reads (4 KiB x 300).
    let mut r_lats = Vec::with_capacity(300);
    let t0 = Instant::now();
    for i in 0..300 {
        let s = Instant::now();
        let data = client
            .read_file(&format!("/bench/small_{}", i % 80))
            .await
            .unwrap();
        assert_eq!(data.len(), 4096);
        r_lats.push(s.elapsed());
    }
    report_stats(
        "linearizable_read_4k_uncached",
        &mut r_lats,
        t0.elapsed(),
        4096,
    );

    // 3. Follower snapshot reads (4 KiB x 300).
    let follower_client = cluster.client(ReadMode::FollowerSnapshot(0), Duration::ZERO);
    let mut fr_lats = Vec::with_capacity(300);
    let t0 = Instant::now();
    for i in 0..300 {
        let s = Instant::now();
        let data = follower_client
            .read_file(&format!("/bench/small_{}", i % 80))
            .await
            .unwrap();
        assert_eq!(data.len(), 4096);
        fr_lats.push(s.elapsed());
    }
    report_stats(
        "follower_read_4k_uncached",
        &mut fr_lats,
        t0.elapsed(),
        4096,
    );

    // 4. Large streaming write (16 MiB across 4 x 4 MiB distinct non-deduped chunks, 3x replicated).
    let chunk_samples: usize = std::env::var("GRAFTFS_CHUNK_SAMPLES")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&v| v > 0)
        .unwrap_or(20);
    let mut big_16m = vec![0u8; 16 * 1024 * 1024];
    for (i, b) in big_16m.iter_mut().enumerate() {
        *b = ((i * 13 + (i >> 11)) & 0xFF) as u8;
    }
    let mut bw_lats = Vec::with_capacity(chunk_samples);
    let t0 = Instant::now();
    for i in 0..chunk_samples {
        for c in 0..4 {
            let off = c * 4 * 1024 * 1024;
            big_16m[off..off + 8].copy_from_slice(&((i as u64) + 1).to_le_bytes());
        }
        let s = Instant::now();
        client
            .write_file(&format!("/bench/big_{}.bin", i % 4), &big_16m)
            .await
            .unwrap();
        bw_lats.push(s.elapsed());
    }
    report_stats(
        "chunked_write_16mib_3x_replicated",
        &mut bw_lats,
        t0.elapsed(),
        big_16m.len(),
    );

    // 5. Large streaming read (16 MiB).
    let mut br_lats = Vec::with_capacity(chunk_samples);
    let t0 = Instant::now();
    for i in 0..chunk_samples {
        let s = Instant::now();
        let out = client
            .read_file(&format!("/bench/big_{}.bin", i % 4))
            .await
            .unwrap();
        assert_eq!(out.len(), big_16m.len());
        br_lats.push(s.elapsed());
    }
    report_stats(
        "chunked_read_16mib_hedged",
        &mut br_lats,
        t0.elapsed(),
        big_16m.len(),
    );

    // 6. Random sub-block 4 KiB reads inside 16 MiB file (x 100).
    let mut sb_lats = Vec::with_capacity(100);
    let t0 = Instant::now();
    for i in 0..100u64 {
        let off = ((i * 151_337) % (15 * 1024 * 1024)) & !4095;
        let s = Instant::now();
        let slice = client
            .read_range("/bench/big_0.bin", off, 4096)
            .await
            .unwrap();
        assert_eq!(slice.len(), 4096);
        sb_lats.push(s.elapsed());
    }
    report_stats(
        "subblock_random_read_4k_in_16mib",
        &mut sb_lats,
        t0.elapsed(),
        4096,
    );

    // 6b. Warm-cache random sub-block 4 KiB reads inside 16 MiB file (x 300).
    let cached_client = cluster.client(ReadMode::Linearizable, Duration::from_secs(2));
    let warm = cached_client
        .read_range("/bench/big_0.bin", 0, 4096)
        .await
        .unwrap();
    assert_eq!(warm.len(), 4096);
    let mut cached_sb_lats = Vec::with_capacity(300);
    let t0 = Instant::now();
    for i in 0..300u64 {
        let off = ((i * 151_337) % (15 * 1024 * 1024)) & !4095;
        let s = Instant::now();
        let slice = cached_client
            .read_range("/bench/big_0.bin", off, 4096)
            .await
            .unwrap();
        assert_eq!(slice.len(), 4096);
        cached_sb_lats.push(s.elapsed());
    }
    report_stats(
        "subblock_random_read_4k_cached_meta",
        &mut cached_sb_lats,
        t0.elapsed(),
        4096,
    );

    // 7. O(1) CoW clones of 16 MiB file (x 50).
    let mut clone_lats = Vec::with_capacity(50);
    let t0 = Instant::now();
    for i in 0..50 {
        let s = Instant::now();
        client
            .cow_clone("/bench/big_0.bin", &format!("/bench/clone_{i}.bin"))
            .await
            .unwrap();
        clone_lats.push(s.elapsed());
    }
    report_stats(
        "cow_clone_16mib_metadata_only",
        &mut clone_lats,
        t0.elapsed(),
        0,
    );

    println!();
    cluster.shutdown().await;
}
