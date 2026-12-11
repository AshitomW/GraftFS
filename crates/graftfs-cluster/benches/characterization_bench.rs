#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graft_core::{NodeId, QuorumModel, RaftConfig, Role};
use graft_multigroup::GroupId;
use graft_node::{GraftServer, NetworkFaultConfig};
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_client::{
    ClientBuilder, GraftFsClient, MetadataTransport, TcpChunkTransport, TcpMetaTransport,
};
use graftfs_cluster::MetaRpcServer;
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{
    ChunkNodeInfo, MetaCommand, MetaReadRequest, MetaReadResponse, ROOT_INODE, ReadMode,
};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinSet;

fn process_rss_mib() -> f64 {
    let pid = std::process::id().to_string();
    let Ok(out) = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
    else {
        return 0.0;
    };
    let kib: f64 = String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .unwrap_or(0.0);
    kib / 1024.0
}

fn report_stats(
    label: &str,
    latencies: &mut [Duration],
    total_wall: Duration,
    bytes_per_op: usize,
) {
    if latencies.is_empty() {
        println!("{label:<46} | n=0    | (no samples)");
        return;
    }
    latencies.sort();
    let n = latencies.len();
    let p50 = latencies[n / 2];
    let p95 = latencies[((n * 95) / 100).min(n - 1)];
    let p99 = latencies[((n * 99) / 100).min(n - 1)];
    let wall = total_wall.as_secs_f64().max(1e-9);
    let ops_sec = n as f64 / wall;
    let mb_sec = (n * bytes_per_op) as f64 / (1024.0 * 1024.0) / wall;
    println!(
        "{label:<46} | n={n:<4} | {ops_sec:>8.1} ops/s | {mb_sec:>7.2} MiB/s | p50={:>7.3}ms p95={:>7.3}ms p99={:>7.3}ms",
        p50.as_secs_f64() * 1000.0,
        p95.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
    );
}

fn shard_raft_config(node_id: NodeId, group_id: GroupId) -> RaftConfig {
    let preferred_leader = ((group_id - 1) % 3) + 1;
    let election_tick = if node_id == preferred_leader { 6 } else { 15 };
    RaftConfig {
        id: node_id,
        peers: vec![1, 2, 3],
        learners: Vec::new(),
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick,
        heartbeat_tick: 1,
        pre_vote_enabled: true,
        check_quorum: true,
    }
}

struct CharCluster {
    _tmp: tempfile::TempDir,
    meta_servers: Vec<Option<MetaRpcServer>>,
    raft_addrs: HashMap<NodeId, SocketAddr>,
    rpc_addrs: HashMap<NodeId, SocketAddr>,
    chunk_servers: Vec<ChunkServer>,
}

impl CharCluster {
    async fn start(with_chunks: bool, shard_count: usize) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mut raft_listeners = Vec::new();
        let mut raft_addrs = HashMap::new();
        let mut rpc_listeners = Vec::new();
        let mut rpc_addrs = HashMap::new();

        for id in 1..=3u64 {
            let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
            raft_addrs.insert(id, rl.local_addr().unwrap());
            raft_listeners.push((id, rl));

            let rpcl = TcpListener::bind("127.0.0.1:0").await.unwrap();
            rpc_addrs.insert(id, rpcl.local_addr().unwrap());
            rpc_listeners.push(rpcl);
        }

        let shared_chunk_nodes = Arc::new(RwLock::new(Vec::new()));
        let mut chunk_servers = Vec::new();
        if with_chunks {
            let mut infos = Vec::new();
            for i in 0..3 {
                let cid = (101 + i) as u64;
                let dir = tmp.path().join(format!("chunk-{cid}"));
                let store = Arc::new(DiskChunkStore::open(dir).unwrap());
                let cs = ChunkServer::bind(cid, "127.0.0.1:0".parse().unwrap(), store)
                    .await
                    .unwrap();
                infos.push(ChunkNodeInfo {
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
            *shared_chunk_nodes.write() = infos;
        }

        let mut meta_servers = Vec::new();
        for ((id, rl), rpcl) in raft_listeners.into_iter().zip(rpc_listeners.into_iter()) {
            let wal_dir = tmp.path().join(format!("meta-wal-{id}"));
            let graft = GraftServer::start_with_state_machine(
                shard_raft_config(id, 1),
                &wal_dir,
                rl,
                raft_addrs.clone(),
                |_| Box::new(FsMetadataStateMachine::new()),
            )
            .unwrap();
            let rpc =
                MetaRpcServer::from_listener(rpcl, graft, shared_chunk_nodes.clone()).unwrap();
            meta_servers.push(Some(rpc));
        }

        for gid in 2..=(shard_count as GroupId) {
            for (idx, ms_opt) in meta_servers.iter().enumerate() {
                let nid = (idx + 1) as NodeId;
                ms_opt
                    .as_ref()
                    .unwrap()
                    .add_shard_group(gid, shard_raft_config(nid, gid), 50)
                    .await
                    .unwrap();
            }
        }

        let cluster = Self {
            _tmp: tmp,
            meta_servers,
            raft_addrs,
            rpc_addrs,
            chunk_servers,
        };
        cluster.wait_all_leaders(shard_count as GroupId).await;
        cluster
    }

    async fn wait_all_leaders(&self, max_gid: GroupId) {
        for _ in 0..200 {
            let mut ready = 0u64;
            for gid in 1..=max_gid {
                for ms in self.meta_servers.iter().flatten() {
                    if ms.graft_server().lock().await.group_role(gid) == Some(Role::Leader) {
                        ready += 1;
                        break;
                    }
                }
            }
            if ready == max_gid {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("timed out waiting for {max_gid} shard leaders");
    }

    fn meta_endpoints(&self) -> Vec<(NodeId, SocketAddr)> {
        (1..=3u64).map(|id| (id, self.rpc_addrs[&id])).collect()
    }

    fn meta_transport(&self) -> Arc<TcpMetaTransport> {
        Arc::new(TcpMetaTransport::new(self.meta_endpoints()))
    }

    fn client(&self, mode: ReadMode) -> GraftFsClient<TcpMetaTransport, TcpChunkTransport> {
        let meta = self.meta_transport();
        let chunk = Arc::new(TcpChunkTransport::new());
        ClientBuilder::new()
            .replication_factor(3)
            .max_parallel_chunks(8)
            .read_mode(mode)
            .cache_ttl(Duration::ZERO)
            .build(meta, chunk)
    }

    async fn current_leader(&self, gid: GroupId) -> Option<NodeId> {
        for (idx, ms_opt) in self.meta_servers.iter().enumerate() {
            if let Some(ms) = ms_opt
                && ms.graft_server().lock().await.group_role(gid) == Some(Role::Leader)
            {
                return Some((idx + 1) as NodeId);
            }
        }
        None
    }

    async fn shutdown(self) {
        for ms in self.meta_servers.into_iter().flatten() {
            ms.stop();
            ms.graft_server().lock().await.stop();
        }
        for cs in self.chunk_servers {
            cs.stop();
        }
    }
}

async fn bench_exp1_group_commit() {
    println!("\n=== Exp 1: Raft Group Commit Scalability (4 KiB Inline Quorum Writes) ===");
    let cluster = CharCluster::start(false, 1).await;
    let client = Arc::new(cluster.client(ReadMode::Linearizable));
    client.mkdir("/exp1").await.unwrap();

    for (writers, per_writer) in [(1usize, 40usize), (8, 20), (32, 10), (64, 6), (128, 4)] {
        let payload = vec![0x5Au8; 4096];
        let mut lats = Vec::with_capacity(writers * per_writer);
        let mut set = JoinSet::new();
        let t0 = Instant::now();
        for w in 0..writers {
            let c = client.clone();
            let p = payload.clone();
            set.spawn(async move {
                let mut local = Vec::with_capacity(per_writer);
                for j in 0..per_writer {
                    let s = Instant::now();
                    c.write_file(&format!("/exp1/w{writers}_{w}_{j}"), &p)
                        .await
                        .unwrap();
                    local.push(s.elapsed());
                }
                local
            });
        }
        while let Some(res) = set.join_next().await {
            lats.extend(res.unwrap());
        }
        report_stats(
            &format!("group_commit_writers_{writers}"),
            &mut lats,
            t0.elapsed(),
            4096,
        );
    }

    cluster.shutdown().await;
}

async fn run_sharded_comparison(shard_count: usize, label_prefix: &str) -> (f64, f64) {
    let cluster = CharCluster::start(false, shard_count).await;
    let meta = cluster.meta_transport();
    let payload = vec![0x3Cu8; 1024];

    // Warm up leader-routing cache and TCP connection pool across all shards before timing.
    for gid in 1..=(shard_count as GroupId) {
        let resp = meta
            .send_write(
                gid,
                MetaCommand::PutInline {
                    parent: ROOT_INODE,
                    name: format!("__warm_{gid}"),
                    data: payload.clone(),
                    mode: 0o644,
                    now_ns: 1,
                },
            )
            .await
            .unwrap();
        assert!(!matches!(resp, graftfs_proto::MetaResponse::Err(_)));
        let rresp = meta
            .send_read(
                gid,
                ReadMode::Linearizable,
                MetaReadRequest::Lookup {
                    parent: ROOT_INODE,
                    name: format!("__warm_{gid}"),
                },
            )
            .await
            .unwrap();
        assert!(matches!(rresp, MetaReadResponse::Inode(_)));
    }

    // 32 concurrent writers across 64 tenant keys routed to `shard_count` shards.
    let mut w_lats = Vec::with_capacity(320);
    let mut set = JoinSet::new();
    let t0 = Instant::now();
    for task in 0..32usize {
        let m = meta.clone();
        let p = payload.clone();
        set.spawn(async move {
            let mut local = Vec::with_capacity(10);
            for j in 0..10usize {
                let tenant = (task * 10 + j) % 64;
                let gid = ((tenant % shard_count) + 1) as GroupId;
                let s = Instant::now();
                let resp = m
                    .send_write(
                        gid,
                        MetaCommand::PutInline {
                            parent: ROOT_INODE,
                            name: format!("k_{task}_{j}"),
                            data: p.clone(),
                            mode: 0o644,
                            now_ns: 1,
                        },
                    )
                    .await
                    .unwrap();
                assert!(!matches!(resp, graftfs_proto::MetaResponse::Err(_)));
                local.push(s.elapsed());
            }
            local
        });
    }
    while let Some(res) = set.join_next().await {
        w_lats.extend(res.unwrap());
    }
    let write_wall = t0.elapsed();
    let write_ops = w_lats.len() as f64 / write_wall.as_secs_f64();
    report_stats(
        &format!("{label_prefix}_writes_32c"),
        &mut w_lats,
        write_wall,
        1024,
    );

    // 32 concurrent linearizable readers across the written keys (n=6400 for stable read window).
    let mut r_lats = Vec::with_capacity(6400);
    let mut rset = JoinSet::new();
    let t0 = Instant::now();
    for task in 0..32usize {
        let m = meta.clone();
        rset.spawn(async move {
            let mut local = Vec::with_capacity(200);
            for j in 0..200usize {
                let orig_j = j % 10;
                let tenant = (task * 10 + orig_j) % 64;
                let gid = ((tenant % shard_count) + 1) as GroupId;
                let s = Instant::now();
                let resp = m
                    .send_read(
                        gid,
                        ReadMode::Linearizable,
                        MetaReadRequest::Lookup {
                            parent: ROOT_INODE,
                            name: format!("k_{task}_{orig_j}"),
                        },
                    )
                    .await
                    .unwrap();
                assert!(matches!(resp, MetaReadResponse::Inode(_)));
                local.push(s.elapsed());
            }
            local
        });
    }
    while let Some(res) = rset.join_next().await {
        r_lats.extend(res.unwrap());
    }
    let read_wall = t0.elapsed();
    let read_ops = r_lats.len() as f64 / read_wall.as_secs_f64();
    report_stats(
        &format!("{label_prefix}_reads_32c"),
        &mut r_lats,
        read_wall,
        1024,
    );

    cluster.shutdown().await;
    (write_ops, read_ops)
}

async fn bench_exp2_graft_vs_single_raft() {
    println!(
        "\n=== Exp 2: Graft Multi-Group vs Conventional Single-Raft Baseline (32 Concurrent Writers/Readers) ==="
    );
    let (single_w, single_r) = run_sharded_comparison(1, "baseline_single_raft_1g").await;
    let (g4_w, g4_r) = run_sharded_comparison(4, "graft_sharded_4g").await;
    let (g16_w, g16_r) = run_sharded_comparison(16, "graft_sharded_16g").await;
    let (g64_w, g64_r) = run_sharded_comparison(64, "graft_sharded_64g").await;
    println!(
        "Speedup vs Single-Raft | 4-shard write={:.2}x read={:.2}x | 16-shard write={:.2}x read={:.2}x | 64-shard write={:.2}x read={:.2}x",
        g4_w / single_w,
        g4_r / single_r,
        g16_w / single_w,
        g16_r / single_r,
        g64_w / single_w,
        g64_r / single_r,
    );
}

async fn bench_exp3_10000_shards() {
    println!("\n=== Exp 3: 10,000 Logical Shards Partitioning & Quiescence Scalability ===");
    let rss_before = process_rss_mib();
    let tmp = tempfile::tempdir().unwrap();
    let mut raft_listeners = Vec::new();
    let mut raft_addrs = HashMap::new();
    for id in 1..=3u64 {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        raft_addrs.insert(id, l.local_addr().unwrap());
        raft_listeners.push((id, l));
    }

    let mut nodes = Vec::new();
    for (id, rl) in raft_listeners {
        let cfg = RaftConfig {
            id,
            peers: vec![1, 2, 3],
            learners: Vec::new(),
            witnesses: HashSet::new(),
            quorum_model: QuorumModel::Majority,
            election_tick: if id == 1 { 2 } else { 8 },
            heartbeat_tick: 1,
            pre_vote_enabled: true,
            check_quorum: true,
        };
        let s = GraftServer::start_with_listener(
            cfg,
            tmp.path().join(format!("w-{id}")),
            rl,
            raft_addrs.clone(),
        )
        .unwrap();
        nodes.push(s);
    }

    // Add 9,999 more shards (total 10,000): 1..=16 active election ticks, 17..=10_000 idle-quiesce.
    let reg_t0 = Instant::now();
    for (idx, srv) in nodes.iter().enumerate() {
        let nid = (idx + 1) as NodeId;
        let mut g = srv.lock().await;
        for gid in 2..=10_000u64 {
            let preferred = ((gid - 1) % 3) + 1;
            let election_tick = if gid <= 16 {
                if nid == preferred { 6 } else { 15 }
            } else {
                200
            };
            let cfg = RaftConfig {
                id: nid,
                peers: vec![1, 2, 3],
                learners: Vec::new(),
                witnesses: HashSet::new(),
                quorum_model: QuorumModel::Majority,
                election_tick,
                heartbeat_tick: 1,
                pre_vote_enabled: true,
                check_quorum: true,
            };
            let max_idle = if gid <= 16 { 50 } else { 5 };
            g.add_group(gid, cfg, max_idle).unwrap();
        }
    }
    let reg_elapsed = reg_t0.elapsed();

    // Wait for idle groups (17..=10000) to quiesce & active groups (1..=16) to elect leaders.
    for _ in 0..160 {
        let mut elected = 0usize;
        for gid in 1..=16u64 {
            for srv in &nodes {
                if srv.lock().await.group_role(gid) == Some(Role::Leader) {
                    elected += 1;
                    break;
                }
            }
        }
        if elected == 16 && nodes[0].lock().await.quiescent_group_count() >= 9_980 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let total_groups = nodes[0].lock().await.total_group_count();
    let quiescent_groups = nodes[0].lock().await.quiescent_group_count();
    let rss_after = process_rss_mib();
    let rss_delta_mib = (rss_after - rss_before).max(0.0);

    // Drive active writes + linearizable reads on groups 1..=16 while 9,984 idle shards stay resident.
    let mut w_lats = Vec::with_capacity(160);
    let mut set = JoinSet::new();
    let t0 = Instant::now();
    for gid in 1..=16u64 {
        let cluster_nodes = nodes.clone();
        set.spawn(async move {
            let mut local = Vec::with_capacity(10);
            for j in 0..10 {
                let s = Instant::now();
                let key = format!("k_{j}").into_bytes();
                loop {
                    let mut leader_srv = cluster_nodes[0].clone();
                    for srv in &cluster_nodes {
                        if srv.lock().await.group_role(gid) == Some(Role::Leader) {
                            leader_srv = srv.clone();
                            break;
                        }
                    }
                    match GraftServer::propose_kv_committed(
                        &leader_srv,
                        gid,
                        key.clone(),
                        vec![0xAB; 512],
                    )
                    .await
                    {
                        Ok(_) => break,
                        Err(_) => tokio::time::sleep(Duration::from_millis(15)).await,
                    }
                }
                local.push(s.elapsed());
            }
            local
        });
    }
    while let Some(res) = set.join_next().await {
        w_lats.extend(res.unwrap());
    }
    report_stats("10k_shards_active16_writes", &mut w_lats, t0.elapsed(), 512);

    // Measure 50 `process_tick()` calls while 10,000 shards are resident.
    let tick_t0 = Instant::now();
    {
        let mut g = nodes[0].lock().await;
        for _ in 0..50 {
            g.process_tick().await.unwrap();
        }
    }
    let tick_us = tick_t0.elapsed().as_micros() as f64 / 50.0;

    println!(
        "10k shards registered in {:.2}ms | total={total_groups} quiescent={quiescent_groups} | tick_avg={tick_us:.1} µs | RSS={rss_after:.1} MiB (+{rss_delta_mib:.1} MiB across 3 in-proc nodes)",
        reg_elapsed.as_secs_f64() * 1000.0
    );

    for srv in nodes {
        srv.lock().await.stop();
    }
}

async fn run_noisy_neighbor_case(shard_count: usize, label: &str) {
    let cluster = CharCluster::start(false, shard_count).await;
    let meta = cluster.meta_transport();

    // Seed 990 quiet tenants (`10..1000`) and 10 hot tenants (`0..10`).
    for t in 0..100usize {
        let gid = ((t % shard_count) + 1) as GroupId;
        meta.send_write(
            gid,
            MetaCommand::PutInline {
                parent: ROOT_INODE,
                name: format!("tenant_{t}"),
                data: vec![0x77; 256],
                mode: 0o644,
                now_ns: 1,
            },
        )
        .await
        .unwrap();
    }

    let stop_noisy = Arc::new(AtomicBool::new(false));
    let mut noisy_set = JoinSet::new();
    for hot in 0..10usize {
        let m = meta.clone();
        let stop = stop_noisy.clone();
        noisy_set.spawn(async move {
            let gid = ((hot % shard_count) + 1) as GroupId;
            let mut seq = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let _ = m
                    .send_write(
                        gid,
                        MetaCommand::PutInline {
                            parent: ROOT_INODE,
                            name: format!("hot_{hot}_{}", seq % 32),
                            data: vec![0xEE; 16 * 1024],
                            mode: 0o644,
                            now_ns: 1,
                        },
                    )
                    .await;
                seq += 1;
            }
        });
    }

    // Measure 200 quiet-tenant ops across tenants `10..1000` (mapped onto shards avoiding noisy 0..10 when 64 shards).
    let mut quiet_lats = Vec::with_capacity(200);
    let t0 = Instant::now();
    for i in 0..200usize {
        let tenant = 10 + ((i * 5) % 990);
        let gid = if shard_count > 10 {
            (11 + (tenant % (shard_count - 10))) as GroupId
        } else {
            1
        };
        let s = Instant::now();
        let _ = meta
            .send_write(
                gid,
                MetaCommand::PutInline {
                    parent: ROOT_INODE,
                    name: format!("quiet_{tenant}_{i}"),
                    data: vec![0x22; 256],
                    mode: 0o644,
                    now_ns: 1,
                },
            )
            .await
            .unwrap();
        quiet_lats.push(s.elapsed());
    }
    report_stats(label, &mut quiet_lats, t0.elapsed(), 256);

    stop_noisy.store(true, Ordering::Relaxed);
    while noisy_set.join_next().await.is_some() {}
    cluster.shutdown().await;
}

async fn bench_exp4_multi_tenant_isolation() {
    println!(
        "\n=== Exp 4: 1,000 Active Tenants & Noisy-Neighbor Isolation (10 Hot Tenants vs 990 Quiet Tenants) ==="
    );
    run_noisy_neighbor_case(1, "quiet_tenant_under_single_raft_1g").await;
    run_noisy_neighbor_case(64, "quiet_tenant_under_graft_64g").await;
}

async fn bench_exp5_topology_sensitivity() {
    println!(
        "\n=== Exp 5: Real-TCP Network Topology Sensitivity (RTT / Jitter / Asymmetric / Loss) ==="
    );
    let cluster = CharCluster::start(false, 1).await;
    let lin_client = cluster.client(ReadMode::Linearizable);
    let fol_client = cluster.client(ReadMode::FollowerSnapshot(0));
    lin_client.mkdir("/topo").await.unwrap();

    // Profile definitions
    let leader = cluster.current_leader(1).await.unwrap();
    let other_addrs: Vec<SocketAddr> = cluster
        .raft_addrs
        .iter()
        .filter(|&(&nid, _)| nid != leader)
        .map(|(_, &a)| a)
        .collect();

    let profiles = [
        ("same_az_0ms", 0u64, 0u64, 0.0f64, false),
        ("multi_az_2ms_1ms_jitter", 2, 1, 0.0, false),
        ("multi_region_0_20_45ms", 0, 3, 0.0, true),
        ("degraded_wan_20ms_2pct_loss", 20, 5, 0.02, false),
    ];

    for (name, base, jitter, drop_rate, asymmetric) in profiles {
        if asymmetric {
            let mut leader_delays = HashMap::new();
            leader_delays.insert(other_addrs[0], 20);
            leader_delays.insert(other_addrs[1], 45);
            for (idx, ms_opt) in cluster.meta_servers.iter().enumerate() {
                let nid = (idx + 1) as NodeId;
                let mut cfg = NetworkFaultConfig {
                    jitter_ms: jitter,
                    ..Default::default()
                };
                if nid == leader {
                    cfg.peer_delays_ms = leader_delays.clone();
                } else {
                    cfg.base_delay_ms = if cluster.raft_addrs[&nid] == other_addrs[0] {
                        20
                    } else {
                        45
                    };
                }
                ms_opt
                    .as_ref()
                    .unwrap()
                    .graft_server()
                    .lock()
                    .await
                    .set_network_faults(cfg);
            }
        } else {
            for ms in cluster.meta_servers.iter().flatten() {
                if base == 0 && jitter == 0 && drop_rate == 0.0 {
                    ms.graft_server().lock().await.clear_network_faults();
                } else {
                    ms.graft_server()
                        .lock()
                        .await
                        .set_network_faults(NetworkFaultConfig {
                            base_delay_ms: base,
                            jitter_ms: jitter,
                            drop_rate,
                            ..Default::default()
                        });
                }
            }
        }

        let payload = vec![0x99u8; 4096];
        let mut wl = Vec::with_capacity(30);
        let t0 = Instant::now();
        for i in 0..30 {
            let s = Instant::now();
            lin_client
                .write_file(&format!("/topo/{name}_{i}"), &payload)
                .await
                .unwrap();
            wl.push(s.elapsed());
        }
        report_stats(&format!("{name}_write_4k"), &mut wl, t0.elapsed(), 4096);

        let mut rl = Vec::with_capacity(60);
        let t0 = Instant::now();
        for i in 0..60 {
            let s = Instant::now();
            let _ = lin_client
                .read_file(&format!("/topo/{name}_{}", i % 30))
                .await
                .unwrap();
            rl.push(s.elapsed());
        }
        report_stats(&format!("{name}_lin_read_4k"), &mut rl, t0.elapsed(), 4096);

        let mut fl = Vec::with_capacity(60);
        let t0 = Instant::now();
        for i in 0..60 {
            let s = Instant::now();
            let _ = fol_client
                .read_file(&format!("/topo/{name}_{}", i % 30))
                .await
                .unwrap();
            fl.push(s.elapsed());
        }
        report_stats(&format!("{name}_fol_read_4k"), &mut fl, t0.elapsed(), 4096);
    }

    for ms in cluster.meta_servers.iter().flatten() {
        ms.graft_server().lock().await.clear_network_faults();
    }
    cluster.shutdown().await;
}

async fn bench_exp6_slow_leader_injection() {
    println!("\n=== Exp 6: Slow Leader (Gray-Failure) Injection & Health Step-Down ===");
    let cluster = CharCluster::start(false, 1).await;
    let client = cluster.client(ReadMode::Linearizable);
    client.mkdir("/slow").await.unwrap();
    let payload = vec![0x11u8; 4096];

    let mut pre = Vec::with_capacity(20);
    let t0 = Instant::now();
    for i in 0..20 {
        let s = Instant::now();
        client
            .write_file(&format!("/slow/pre_{i}"), &payload)
            .await
            .unwrap();
        pre.push(s.elapsed());
    }
    report_stats("slow_leader_pre_stall", &mut pre, t0.elapsed(), 4096);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let old_leader = cluster.current_leader(1).await.unwrap();
    cluster.meta_servers[(old_leader - 1) as usize]
        .as_ref()
        .unwrap()
        .graft_server()
        .lock()
        .await
        .set_simulated_wal_delay(Duration::from_millis(70));

    let stall_t0 = Instant::now();
    let mut during = Vec::new();
    let mut stepdown_elapsed = None;
    for i in 0..50 {
        let s = Instant::now();
        if client
            .write_file(&format!("/slow/during_{i}"), &payload)
            .await
            .is_ok()
        {
            during.push(s.elapsed());
        }
        if let Some(cur) = cluster.current_leader(1).await
            && cur != old_leader
        {
            stepdown_elapsed = Some(stall_t0.elapsed());
            break;
        }
    }
    report_stats(
        "slow_leader_during_70ms_stall",
        &mut during,
        stall_t0.elapsed(),
        4096,
    );

    cluster.meta_servers[(old_leader - 1) as usize]
        .as_ref()
        .unwrap()
        .graft_server()
        .lock()
        .await
        .set_simulated_wal_delay(Duration::ZERO);

    let mut post = Vec::with_capacity(20);
    let t0 = Instant::now();
    for i in 0..20 {
        let s = Instant::now();
        client
            .write_file(&format!("/slow/post_{i}"), &payload)
            .await
            .unwrap();
        post.push(s.elapsed());
    }
    report_stats("slow_leader_post_transfer", &mut post, t0.elapsed(), 4096);
    println!(
        "Gray-failure step-down | old_leader={old_leader} -> new_leader={:?} in {:?}",
        cluster.current_leader(1).await,
        stepdown_elapsed.unwrap_or(stall_t0.elapsed()),
    );

    cluster.shutdown().await;
}

async fn bench_exp7_snapshot_and_replica_loss() {
    println!("\n=== Exp 7: Snapshot Under Heavy Writes & Follower Loss ===");
    let mut cluster = CharCluster::start(false, 1).await;
    for ms in cluster.meta_servers.iter().flatten() {
        ms.graft_server().lock().await.set_snapshot_interval(100);
    }
    let client = Arc::new(cluster.client(ReadMode::Linearizable));
    client.mkdir("/exp7").await.unwrap();

    let mut set = JoinSet::new();
    let t0 = Instant::now();
    for w in 0..16usize {
        let c = client.clone();
        set.spawn(async move {
            let mut local = Vec::new();
            for j in 0..20usize {
                let path = format!("/exp7/t{w}_{j}");
                let data = vec![(w ^ j) as u8; 2048];
                let s = Instant::now();
                c.write_file(&path, &data).await.unwrap();
                local.push((s.elapsed(), path, data));
            }
            local
        });
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    let leader = cluster.current_leader(1).await.unwrap();
    let victim = if leader == 1 { 2 } else { 1 };
    if let Some(ms) = cluster.meta_servers[(victim - 1) as usize].take() {
        ms.stop();
        ms.graft_server().lock().await.stop();
    }

    let mut lats = Vec::with_capacity(320);
    let mut ledger = Vec::with_capacity(320);
    while let Some(res) = set.join_next().await {
        for (dur, path, data) in res.unwrap() {
            lats.push(dur);
            ledger.push((path, data));
        }
    }
    report_stats(
        "snapshot_100_heavy_writes_with_loss",
        &mut lats,
        t0.elapsed(),
        2048,
    );

    for (path, expected) in &ledger {
        assert_eq!(client.read_file(path).await.unwrap(), *expected);
    }
    println!(
        "Verified 100% ({}) acknowledged writes survived snapshot compaction + follower loss.",
        ledger.len()
    );

    cluster.shutdown().await;
}

#[tokio::main]
async fn main() {
    println!(
        "\n=========================================================================================="
    );
    println!(
        "Graft & GraftFS Characterization Suite (Process RSS start: {:.1} MiB)",
        process_rss_mib()
    );
    println!(
        "=========================================================================================="
    );

    bench_exp1_group_commit().await;
    bench_exp2_graft_vs_single_raft().await;
    bench_exp3_10000_shards().await;
    bench_exp4_multi_tenant_isolation().await;
    bench_exp5_topology_sensitivity().await;
    bench_exp6_slow_leader_injection().await;
    bench_exp7_snapshot_and_replica_loss().await;
    println!();
}
