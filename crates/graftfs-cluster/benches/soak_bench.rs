#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graft_core::{NodeId, QuorumModel, RaftConfig, Role};
use graft_node::GraftServer;
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_client::{ClientBuilder, GraftFsClient, TcpChunkTransport, TcpMetaTransport};
use graftfs_cluster::MetaRpcServer;
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{ChunkNodeInfo, ReadMode};
use parking_lot::{Mutex as SyncMutex, RwLock};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;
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

fn dir_size_kib(path: &Path) -> u64 {
    let mut bytes = 0u64;
    if let Ok(entries) = std::fs::read_dir(path) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                bytes += dir_size_kib(&p) * 1024;
            } else if let Ok(meta) = std::fs::metadata(&p) {
                bytes += meta.len();
            }
        }
    }
    bytes / 1024
}

fn raft_cfg(id: NodeId) -> RaftConfig {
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

async fn bind_retry(addr: SocketAddr) -> TcpListener {
    for _ in 0..40 {
        if let Ok(l) = TcpListener::bind(addr).await {
            return l;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    TcpListener::bind(addr).await.unwrap()
}

struct SoakCluster {
    tmp: TempDir,
    meta_nodes: Vec<Option<MetaRpcServer>>,
    raft_addrs: HashMap<NodeId, SocketAddr>,
    rpc_addrs: HashMap<NodeId, SocketAddr>,
    wal_dirs: HashMap<NodeId, PathBuf>,
    chunk_servers: Vec<ChunkServer>,
    shared_chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
}

impl SoakCluster {
    async fn start() -> Self {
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
        let mut infos = Vec::new();
        for i in 0..3 {
            let cid = (101 + i) as u64;
            let store =
                Arc::new(DiskChunkStore::open(tmp.path().join(format!("chunk-{cid}"))).unwrap());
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

        let mut meta_nodes = Vec::new();
        for ((id, rl), rpcl) in raft_listeners.into_iter().zip(rpc_listeners.into_iter()) {
            let wal_dir = tmp.path().join(format!("meta-wal-{id}"));
            wal_dirs.insert(id, wal_dir.clone());
            let graft = GraftServer::start_with_state_machine(
                raft_cfg(id),
                &wal_dir,
                rl,
                raft_addrs.clone(),
                |_| Box::new(FsMetadataStateMachine::new()),
            )
            .unwrap();
            graft.lock().await.set_snapshot_interval(150);
            let rpc =
                MetaRpcServer::from_listener(rpcl, graft, shared_chunk_nodes.clone()).unwrap();
            meta_nodes.push(Some(rpc));
        }

        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let mut elected = false;
            for ms in meta_nodes.iter().flatten() {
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
            tmp,
            meta_nodes,
            raft_addrs,
            rpc_addrs,
            wal_dirs,
            chunk_servers,
            shared_chunk_nodes,
        }
    }

    fn client(&self) -> Arc<GraftFsClient<TcpMetaTransport, TcpChunkTransport>> {
        let eps: Vec<(NodeId, SocketAddr)> =
            (1..=3u64).map(|id| (id, self.rpc_addrs[&id])).collect();
        let meta = Arc::new(TcpMetaTransport::new(eps));
        let chunk = Arc::new(TcpChunkTransport::new());
        Arc::new(
            ClientBuilder::new()
                .replication_factor(3)
                .chunk_size(64 * 1024)
                .hedge_delay(Duration::from_millis(15))
                .read_mode(ReadMode::Linearizable)
                .cache_ttl(Duration::from_millis(200))
                .build(meta, chunk),
        )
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

    async fn shutdown(self) {
        for ms in self.meta_nodes.into_iter().flatten() {
            ms.stop();
            ms.graft_server().lock().await.stop();
        }
        for cs in self.chunk_servers {
            cs.stop();
        }
    }
}

#[tokio::main]
async fn main() {
    let soak_secs: u64 = std::env::var("GRAFTFS_SOAK_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30)
        .max(10);

    let mut cluster = SoakCluster::start().await;
    let client = cluster.client();
    client.mkdir("/soak").await.unwrap();

    println!(
        "\n=== GraftFS Long-Running Mixed Workload Soak ({soak_secs}s, Compaction + Snapshots + Recovery) ==="
    );
    println!(
        "{:>9} | {:>10} | {:>11} | {:>11} | {:>10} | {:>9}",
        "elapsed_s", "total_ops", "window_ops", "window_p99", "wal_kib", "rss_mib"
    );

    let ledger: Arc<SyncMutex<HashMap<String, Vec<u8>>>> = Arc::new(SyncMutex::new(HashMap::new()));
    // Per-key async lock map prevents two concurrent writers racing on the exact same key slot.
    let key_locks: Arc<Vec<tokio::sync::Mutex<()>>> =
        Arc::new((0..200).map(|_| tokio::sync::Mutex::new(())).collect());

    let stop = Arc::new(AtomicBool::new(false));
    let total_ops = Arc::new(AtomicU64::new(0));
    let window_lats: Arc<SyncMutex<Vec<Duration>>> = Arc::new(SyncMutex::new(Vec::new()));

    let mut workers = JoinSet::new();
    for worker_id in 0..4usize {
        let c = client.clone();
        let led = ledger.clone();
        let klocks = key_locks.clone();
        let st = stop.clone();
        let ops = total_ops.clone();
        let wl = window_lats.clone();
        workers.spawn(async move {
            let mut rng: u64 = 0x517C_C1B7_2722_0A95 ^ (worker_id as u64 + 1);
            let mut iter = 0u64;
            while !st.load(Ordering::Relaxed) {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let key_idx = (rng as usize) % 200;
                let path = format!("/soak/k_{key_idx}.bin");
                let op_sel = iter % 10;
                iter += 1;

                let _kguard = klocks[key_idx].lock().await;
                let op_t0 = Instant::now();
                match op_sel {
                    // 50% inline write/overwrite (1-4 KiB)
                    0..=4 => {
                        let len = 1024 + (((rng >> 8) as usize) % 3072);
                        let data: Vec<u8> = (0..len)
                            .map(|b| ((b as u64 ^ rng ^ iter) & 0xFF) as u8)
                            .collect();
                        if c.write_file(&path, &data).await.is_ok() {
                            led.lock().insert(path, data);
                        }
                    }
                    // 10% chunked write/overwrite (128 KiB -> 2 x 64 KiB chunks)
                    5 => {
                        let data: Vec<u8> = (0..(128 * 1024))
                            .map(|b| (((b * 7 + (b >> 10) * 13) as u64 ^ rng) & 0xFF) as u8)
                            .collect();
                        if c.write_file(&path, &data).await.is_ok() {
                            led.lock().insert(path, data);
                        }
                    }
                    // 30% linearizable read verification against ledger
                    6..=8 => {
                        let expected = led.lock().get(&path).cloned();
                        if let Some(exp) = expected {
                            let actual = c.read_file(&path).await.unwrap();
                            assert_eq!(actual, exp, "soak read mismatch on {path}");
                        }
                    }
                    // 10% unlink or CoW clone back onto slot
                    _ => {
                        let exists = led.lock().contains_key(&path);
                        if exists && c.remove_file(&path).await.is_ok() {
                            led.lock().remove(&path);
                        }
                    }
                }
                let elapsed = op_t0.elapsed();
                ops.fetch_add(1, Ordering::Relaxed);
                wl.lock().push(elapsed);
            }
        });
    }

    let start = Instant::now();
    let mut prev_ops = 0u64;
    let mut prev_tick = start;
    let mut injected_restart = false;

    while start.elapsed() < Duration::from_secs(soak_secs) {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let elapsed_s = start.elapsed().as_secs_f64();
        let cur_ops = total_ops.load(Ordering::Relaxed);
        let delta_ops = cur_ops.saturating_sub(prev_ops);
        let dt = prev_tick.elapsed().as_secs_f64().max(1e-6);
        prev_ops = cur_ops;
        prev_tick = Instant::now();

        let mut lats = std::mem::take(&mut *window_lats.lock());
        lats.sort();
        let p99_ms = if lats.is_empty() {
            0.0
        } else {
            lats[((lats.len() * 99) / 100).min(lats.len() - 1)].as_secs_f64() * 1000.0
        };
        let wal_kib = dir_size_kib(cluster.tmp.path());
        let rss_mib = process_rss_mib();
        println!(
            "{elapsed_s:>8.1}s | {cur_ops:>10} | {:>9.1}/s | {p99_ms:>9.2}ms | {wal_kib:>10} | {rss_mib:>8.1}",
            delta_ops as f64 / dt,
        );

        // At midpoint, kill 1 follower and restart it from snapshot + compacted WAL while traffic continues.
        if !injected_restart && elapsed_s >= (soak_secs as f64) * 0.45 {
            injected_restart = true;
            let leader = cluster.current_leader().await.unwrap_or(1);
            let victim = if leader == 1 { 2 } else { 1 };
            if let Some(ms) = cluster.meta_nodes[(victim - 1) as usize].take() {
                ms.stop();
                ms.graft_server().lock().await.stop();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            let rl = bind_retry(cluster.raft_addrs[&victim]).await;
            let rpcl = bind_retry(cluster.rpc_addrs[&victim]).await;
            let graft = GraftServer::start_with_state_machine(
                raft_cfg(victim),
                &cluster.wal_dirs[&victim],
                rl,
                cluster.raft_addrs.clone(),
                |_| Box::new(FsMetadataStateMachine::new()),
            )
            .unwrap();
            graft.lock().await.set_snapshot_interval(150);
            let rpc = MetaRpcServer::from_listener(rpcl, graft, cluster.shared_chunk_nodes.clone())
                .unwrap();
            cluster.meta_nodes[(victim - 1) as usize] = Some(rpc);
            println!("  [soak-event] restarted meta follower {victim} from snapshot+WAL");
        }
    }

    stop.store(true, Ordering::Relaxed);
    while let Some(res) = workers.join_next().await {
        res.unwrap();
    }

    // Final bit-for-bit verification of every surviving key in the ledger.
    let final_entries: Vec<(String, Vec<u8>)> = ledger
        .lock()
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for (path, expected) in &final_entries {
        let actual = client.read_file(path).await.unwrap();
        assert_eq!(actual, *expected, "final soak verify mismatch for {path}");
    }
    println!(
        "Soak verification PASSED: {} ops completed, {} surviving keys verified 100% intact (RSS={:.1} MiB).\n",
        total_ops.load(Ordering::Relaxed),
        final_entries.len(),
        process_rss_mib()
    );

    cluster.shutdown().await;
}
