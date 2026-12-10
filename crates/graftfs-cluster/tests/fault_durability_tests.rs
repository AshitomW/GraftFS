#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graft_core::{NodeId, QuorumModel, RaftConfig, Role};
use graft_node::{GraftServer, NetworkFaultConfig};
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_client::{ClientBuilder, GraftFsClient, TcpChunkTransport, TcpMetaTransport};
use graftfs_cluster::{ClusterCoordinator, MetaRpcServer};
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{ChunkNodeInfo, MetaReadRequest, MetaReadResponse};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinSet;

struct FaultTestCluster {
    _tmp: TempDir,
    meta_nodes: Vec<Option<MetaRpcServer>>,
    raft_addrs: HashMap<NodeId, SocketAddr>,
    rpc_addrs: HashMap<NodeId, SocketAddr>,
    wal_dirs: HashMap<NodeId, PathBuf>,
    chunk_servers: Vec<Option<ChunkServer>>,
    shared_chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
    coordinator: Arc<ClusterCoordinator>,
}

async fn bind_with_retry(addr: SocketAddr) -> TcpListener {
    for _ in 0..40 {
        if let Ok(listener) = TcpListener::bind(addr).await {
            return listener;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    TcpListener::bind(addr).await.unwrap()
}

fn raft_config(id: NodeId) -> RaftConfig {
    RaftConfig {
        id,
        peers: vec![1, 2, 3],
        learners: Vec::new(),
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick: 5,
        heartbeat_tick: 1,
        pre_vote_enabled: true,
        check_quorum: true,
    }
}

impl FaultTestCluster {
    async fn start(chunk_count: usize, rf: usize) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mut raft_listeners = Vec::new();
        let mut raft_addrs = HashMap::new();
        let mut rpc_listeners = Vec::new();
        let mut rpc_addrs = HashMap::new();
        let mut wal_dirs = HashMap::new();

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
        let mut chunk_infos = Vec::new();

        for i in 0..chunk_count {
            let cid = (101 + i) as u64;
            let cdir = tmp.path().join(format!("chunk-{cid}"));
            let store = Arc::new(DiskChunkStore::open(&cdir).unwrap());
            let cs = ChunkServer::bind(cid, "127.0.0.1:0".parse().unwrap(), store)
                .await
                .unwrap();
            chunk_infos.push(ChunkNodeInfo {
                node_id: cid,
                addr: cs.local_addr(),
                rack: format!("rack-{i}"),
                zone: format!("zone-{i}"),
                free_bytes: 10 * 1024 * 1024 * 1024,
                health_score: 1.0,
                last_seen_ms: 0,
            });
            chunk_servers.push(Some(cs));
        }
        *shared_chunk_nodes.write() = chunk_infos;

        let mut meta_nodes = Vec::new();
        for ((id, rl), rpcl) in raft_listeners.into_iter().zip(rpc_listeners.into_iter()) {
            let wal_dir = tmp.path().join(format!("meta-wal-{id}"));
            wal_dirs.insert(id, wal_dir.clone());
            let graft = GraftServer::start_with_state_machine(
                raft_config(id),
                &wal_dir,
                rl,
                raft_addrs.clone(),
                |_| Box::new(FsMetadataStateMachine::new()),
            )
            .unwrap();
            let rpc =
                MetaRpcServer::from_listener(rpcl, graft, shared_chunk_nodes.clone()).unwrap();
            meta_nodes.push(Some(rpc));
        }

        let coordinator = Arc::new(ClusterCoordinator::new(
            shared_chunk_nodes.clone(),
            vec![rpc_addrs[&1], rpc_addrs[&2], rpc_addrs[&3]],
            rf,
            Duration::from_nanos(0),
        ));

        let cluster = Self {
            _tmp: tmp,
            meta_nodes,
            raft_addrs,
            rpc_addrs,
            wal_dirs,
            chunk_servers,
            shared_chunk_nodes,
            coordinator,
        };
        cluster.wait_for_leader(None).await;
        cluster
    }

    fn meta_endpoints(&self) -> Vec<(NodeId, SocketAddr)> {
        (1..=3u64).map(|id| (id, self.rpc_addrs[&id])).collect()
    }

    fn client(
        &self,
        rf: usize,
        chunk_size: usize,
    ) -> GraftFsClient<TcpMetaTransport, TcpChunkTransport> {
        let meta = Arc::new(TcpMetaTransport::new(self.meta_endpoints()));
        let chunk = Arc::new(TcpChunkTransport::new());
        ClientBuilder::new()
            .replication_factor(rf)
            .chunk_size(chunk_size)
            .hedge_delay(Duration::from_millis(15))
            .cache_ttl(Duration::from_millis(100))
            .build(meta, chunk)
    }

    async fn current_leader(&self) -> Option<NodeId> {
        for (idx, ms_opt) in self.meta_nodes.iter().enumerate() {
            if let Some(ms) = ms_opt
                && ms.graft_server().lock().await.group_role(1) == Some(Role::Leader)
            {
                return Some((idx + 1) as NodeId);
            }
        }
        None
    }

    async fn wait_for_leader(&self, exclude: Option<NodeId>) -> NodeId {
        for _ in 0..160 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if let Some(lid) = self.current_leader().await
                && Some(lid) != exclude
            {
                return lid;
            }
        }
        panic!("timed out waiting for group 1 leader (exclude={exclude:?})");
    }

    async fn wait_node_role(&self, node_id: NodeId, expected: Role) {
        let idx = (node_id - 1) as usize;
        for _ in 0..160 {
            if let Some(ms) = &self.meta_nodes[idx]
                && ms.graft_server().lock().await.group_role(1) == Some(expected)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("node {node_id} did not reach role {expected:?}");
    }

    async fn kill_meta_node(&mut self, node_id: NodeId) {
        let idx = (node_id - 1) as usize;
        if let Some(ms) = self.meta_nodes[idx].take() {
            ms.stop();
            ms.graft_server().lock().await.stop();
        }
    }

    async fn restart_meta_node(&mut self, node_id: NodeId, snapshot_interval: Option<u64>) {
        let idx = (node_id - 1) as usize;
        let rl = bind_with_retry(self.raft_addrs[&node_id]).await;
        let rpcl = bind_with_retry(self.rpc_addrs[&node_id]).await;
        let wal_dir = &self.wal_dirs[&node_id];
        let graft = GraftServer::start_with_state_machine(
            raft_config(node_id),
            wal_dir,
            rl,
            self.raft_addrs.clone(),
            |_| Box::new(FsMetadataStateMachine::new()),
        )
        .unwrap();
        if let Some(iv) = snapshot_interval {
            graft.lock().await.set_snapshot_interval(iv);
        }
        let rpc =
            MetaRpcServer::from_listener(rpcl, graft, self.shared_chunk_nodes.clone()).unwrap();
        self.meta_nodes[idx] = Some(rpc);
    }

    async fn wait_converged(&self, node_id: NodeId, target_idx: u64) {
        let idx = (node_id - 1) as usize;
        for _ in 0..160 {
            if let Some(ms) = &self.meta_nodes[idx]
                && ms.graft_server().lock().await.last_applied(1) >= target_idx
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("node {node_id} did not converge to applied_index >= {target_idx}");
    }

    async fn leader_commit_index(&self) -> u64 {
        let lid = self.wait_for_leader(None).await;
        let ms = self.meta_nodes[(lid - 1) as usize].as_ref().unwrap();
        ms.graft_server().lock().await.group_commit_index(1)
    }

    async fn shutdown(self) {
        for ms in self.meta_nodes.into_iter().flatten() {
            ms.stop();
            ms.graft_server().lock().await.stop();
        }
        for cs in self.chunk_servers.into_iter().flatten() {
            cs.stop();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_crash_durability_leader_kill_and_wal_recovery() {
    let mut cluster = FaultTestCluster::start(3, 3).await;
    let client = cluster.client(3, 64 * 1024);
    client.mkdir("/dur").await.unwrap();

    let mut ledger: HashMap<String, Vec<u8>> = HashMap::new();
    for i in 0..30 {
        let path = format!("/dur/pre_{i}.txt");
        let data = format!("pre-crash-payload-{i}-data").into_bytes();
        client.write_file(&path, &data).await.unwrap();
        ledger.insert(path, data);
    }
    for i in 0..2 {
        let path = format!("/dur/pre_big_{i}.bin");
        let data: Vec<u8> = (0..(256 * 1024))
            .map(|b| ((b * 7 + i * 31) & 0xFF) as u8)
            .collect();
        client.write_file(&path, &data).await.unwrap();
        ledger.insert(path, data);
    }

    // Hard kill the active leader during/after writes.
    let dead_leader = cluster.wait_for_leader(None).await;
    cluster.kill_meta_node(dead_leader).await;
    let new_leader = cluster.wait_for_leader(Some(dead_leader)).await;
    assert_ne!(new_leader, dead_leader);

    // Continue acknowledging writes under 2-node quorum.
    for i in 0..30 {
        let path = format!("/dur/post_{i}.txt");
        let data = format!("post-kill-payload-{i}-survives").into_bytes();
        client.write_file(&path, &data).await.unwrap();
        ledger.insert(path, data);
    }
    let big_post: Vec<u8> = (0..(256 * 1024))
        .map(|b| ((b * 13 + 99) & 0xFF) as u8)
        .collect();
    client
        .write_file("/dur/post_big.bin", &big_post)
        .await
        .unwrap();
    ledger.insert("/dur/post_big.bin".into(), big_post);

    let commit_idx = cluster.leader_commit_index().await;

    // Cold restart the killed leader on its exact WAL dir and bind addresses.
    cluster.restart_meta_node(dead_leader, None).await;
    cluster.wait_converged(dead_leader, commit_idx).await;

    // Every single acknowledged file must read back identically through client AND on recovered node SM.
    let recovered_ms = cluster.meta_nodes[(dead_leader - 1) as usize]
        .as_ref()
        .unwrap();
    for (path, expected) in &ledger {
        assert_eq!(
            client.read_file(path).await.unwrap(),
            *expected,
            "client mismatch {path}"
        );

        let g = recovered_ms.graft_server().lock().await;
        let sm_resp = g
            .read_state_local(1, |sm| {
                let fs = sm
                    .as_any()
                    .downcast_ref::<FsMetadataStateMachine>()
                    .unwrap();
                fs.query(&MetaReadRequest::ResolveAndGetExtents {
                    path: path.clone(),
                    offset: 0,
                    len: u64::MAX,
                })
            })
            .unwrap();
        match sm_resp {
            MetaReadResponse::FileExtents { inode, extents, .. } => {
                assert_eq!(inode.size, expected.len() as u64);
                if let Some(inline) = inode.inline_data {
                    assert_eq!(inline, *expected);
                } else {
                    assert!(!extents.is_empty());
                }
            }
            other => panic!("unexpected state machine query on recovered node: {other:?}"),
        }
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_network_partition_and_asymmetric_packet_loss() {
    let cluster = FaultTestCluster::start(3, 3).await;
    let client = cluster.client(3, 64 * 1024);
    client.mkdir("/part").await.unwrap();

    let mut ledger = HashMap::new();
    for i in 0..10 {
        let p = format!("/part/before_{i}.dat");
        let d = vec![i as u8; 1024];
        client.write_file(&p, &d).await.unwrap();
        ledger.insert(p, d);
    }

    // Phase A: Partition the current leader from both followers via real-TCP packet dropping.
    let old_leader = cluster.wait_for_leader(None).await;
    let leader_raft_addr = cluster.raft_addrs[&old_leader];
    let mut follower_addrs = HashSet::new();
    for (&nid, &addr) in &cluster.raft_addrs {
        if nid != old_leader {
            follower_addrs.insert(addr);
        }
    }

    cluster.meta_nodes[(old_leader - 1) as usize]
        .as_ref()
        .unwrap()
        .graft_server()
        .lock()
        .await
        .set_network_faults(NetworkFaultConfig {
            blocked_peers: follower_addrs,
            ..Default::default()
        });
    for &nid in cluster.raft_addrs.keys() {
        if nid != old_leader {
            cluster.meta_nodes[(nid - 1) as usize]
                .as_ref()
                .unwrap()
                .graft_server()
                .lock()
                .await
                .set_network_faults(NetworkFaultConfig {
                    blocked_peers: HashSet::from([leader_raft_addr]),
                    ..Default::default()
                });
        }
    }

    // Wait for CheckQuorum stepdown on old leader and election on majority partition.
    cluster.wait_node_role(old_leader, Role::Follower).await;
    let new_leader = cluster.wait_for_leader(Some(old_leader)).await;
    assert_ne!(new_leader, old_leader);

    for i in 0..20 {
        let p = format!("/part/during_{i}.dat");
        let d = format!("partition-write-{i}").into_bytes();
        client.write_file(&p, &d).await.unwrap();
        ledger.insert(p, d);
    }
    let majority_commit = cluster.leader_commit_index().await;

    // Heal partition and verify old leader converges with zero data loss.
    for ms in cluster.meta_nodes.iter().flatten() {
        ms.graft_server().lock().await.clear_network_faults();
    }
    cluster.wait_converged(old_leader, majority_commit).await;

    // Phase B: Inject WAN latency + jitter + 5% packet loss and verify reliable commits.
    for ms in cluster.meta_nodes.iter().flatten() {
        ms.graft_server()
            .lock()
            .await
            .set_network_faults(NetworkFaultConfig {
                base_delay_ms: 8,
                jitter_ms: 4,
                drop_rate: 0.05,
                ..Default::default()
            });
    }
    for i in 0..25 {
        let p = format!("/part/lossy_{i}.dat");
        let d = format!("wan-lossy-{i}-ok").into_bytes();
        client.write_file(&p, &d).await.unwrap();
        ledger.insert(p, d);
    }
    for ms in cluster.meta_nodes.iter().flatten() {
        ms.graft_server().lock().await.clear_network_faults();
    }

    for (path, expected) in &ledger {
        assert_eq!(client.read_file(path).await.unwrap(), *expected);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_slow_leader_gray_failure_step_down() {
    let cluster = FaultTestCluster::start(3, 3).await;
    let client = cluster.client(3, 64 * 1024);
    client.mkdir("/gray").await.unwrap();

    // Prime peers with healthy heartbeats & gossip before injecting disk stall.
    for i in 0..5 {
        client
            .write_file(&format!("/gray/init_{i}"), b"ok")
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(250)).await;

    let slow_leader = cluster.wait_for_leader(None).await;
    cluster.meta_nodes[(slow_leader - 1) as usize]
        .as_ref()
        .unwrap()
        .graft_server()
        .lock()
        .await
        .set_simulated_wal_delay(Duration::from_millis(70));

    let mut ledger = HashMap::new();
    let mut transferred = false;
    for i in 0..50 {
        let p = format!("/gray/w_{i}");
        let d = format!("gray-write-{i}").into_bytes();
        if client.write_file(&p, &d).await.is_ok() {
            ledger.insert(p, d);
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        if let Some(cur) = cluster.current_leader().await
            && cur != slow_leader
        {
            transferred = true;
            break;
        }
    }

    assert!(
        transferred,
        "slow leader {slow_leader} failed to transfer leadership under 70ms fsync stall"
    );

    // Clear stall and confirm post-transfer writes & all prior acknowledged writes succeed cleanly.
    cluster.meta_nodes[(slow_leader - 1) as usize]
        .as_ref()
        .unwrap()
        .graft_server()
        .lock()
        .await
        .set_simulated_wal_delay(Duration::ZERO);

    client.write_file("/gray/after", b"healthy").await.unwrap();
    ledger.insert("/gray/after".into(), b"healthy".to_vec());

    for (path, expected) in &ledger {
        assert_eq!(client.read_file(path).await.unwrap(), *expected);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_snapshot_under_heavy_concurrent_writes_and_recovery() {
    let mut cluster = FaultTestCluster::start(3, 3).await;
    for ms in cluster.meta_nodes.iter().flatten() {
        ms.graft_server().lock().await.set_snapshot_interval(30);
    }

    let client = Arc::new(cluster.client(3, 64 * 1024));
    client.mkdir("/snap").await.unwrap();

    let mut set = JoinSet::new();
    for task_id in 0..16u64 {
        let c = client.clone();
        set.spawn(async move {
            let mut local = Vec::new();
            for j in 0..20u64 {
                let p = format!("/snap/t{task_id}_f{j}.bin");
                let d = vec![(task_id ^ j) as u8; 512];
                c.write_file(&p, &d).await.unwrap();
                if j % 5 == 0 {
                    assert_eq!(c.read_file(&p).await.unwrap(), d);
                }
                local.push((p, d));
            }
            local
        });
    }

    let mut ledger = Vec::new();
    while let Some(res) = set.join_next().await {
        ledger.extend(res.unwrap());
    }

    let leader = cluster.wait_for_leader(None).await;
    let victim = if leader == 1 { 2 } else { 1 };
    let commit_idx = cluster.leader_commit_index().await;
    assert!(commit_idx >= 300);

    // Crash & recover follower from its snapshot + compacted WAL.
    cluster.kill_meta_node(victim).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    cluster.restart_meta_node(victim, Some(30)).await;
    cluster.wait_converged(victim, commit_idx).await;

    for (path, expected) in &ledger {
        assert_eq!(client.read_file(path).await.unwrap(), *expected);
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_replica_loss_during_chunked_writes() {
    let mut cluster = FaultTestCluster::start(4, 3).await;
    let client = cluster.client(3, 64 * 1024);
    client.mkdir("/chunkloss").await.unwrap();

    let mut ledger = HashMap::new();
    for i in 0..4usize {
        let path = format!("/chunkloss/f_{i}.bin");
        let data: Vec<u8> = (0..(256 * 1024))
            .map(|b| ((b * 17 + (b >> 10) * 31 + i * 53) & 0xFF) as u8)
            .collect();
        client.write_file(&path, &data).await.unwrap();
        ledger.insert(path, data);
    }

    // Lose 1 chunk server (104) AND 1 metadata follower mid-workload.
    let meta_leader = cluster.wait_for_leader(None).await;
    let dead_meta = if meta_leader == 1 { 2 } else { 1 };
    cluster.kill_meta_node(dead_meta).await;

    if let Some(cs) = cluster.chunk_servers[3].take() {
        cs.stop();
    }
    // Probe updates health_score=0.0 on dead node 104 so placement routes around it.
    cluster.coordinator.probe_chunk_nodes().await;

    for i in 4..6usize {
        let path = format!("/chunkloss/f_{i}.bin");
        let data: Vec<u8> = (0..(256 * 1024))
            .map(|b| ((b * 23 + (b >> 10) * 37 + i * 19) & 0xFF) as u8)
            .collect();
        client.write_file(&path, &data).await.unwrap();
        ledger.insert(path, data);
    }

    // Trigger coordinator self-healing re-replication onto surviving chunk servers [101, 102, 103].
    let healed = cluster
        .coordinator
        .repair_under_replicated_once(1)
        .await
        .unwrap();
    assert!(healed >= 1, "expected under-replicated chunks to heal");

    for (path, expected) in &ledger {
        assert_eq!(client.read_file(path).await.unwrap(), *expected);
    }

    cluster.shutdown().await;
}
