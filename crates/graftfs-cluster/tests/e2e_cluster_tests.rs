#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graft_blob::{compute_sha256, digest_to_hex};
use graft_core::{NodeId, QuorumModel, RaftConfig, Role};
use graft_node::GraftServer;
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_client::{ClientBuilder, GraftFsClient, TcpChunkTransport, TcpMetaTransport};
use graftfs_cluster::{ClusterCoordinator, MetaRpcServer};
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{ChunkNodeInfo, MetaCommand, MetaReadRequest, MetaReadResponse, ReadMode};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

struct TestCluster {
    _tmp: TempDir,
    meta_servers: Vec<MetaRpcServer>,
    meta_addrs: Vec<(NodeId, SocketAddr)>,
    chunk_servers: Vec<(ChunkServer, std::path::PathBuf)>,
    shared_chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
    coordinator: Arc<ClusterCoordinator>,
}

impl TestCluster {
    async fn start(chunk_count: usize, rf: usize) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mut raft_listeners = Vec::new();
        let mut raft_addrs = HashMap::new();
        let mut rpc_listeners = Vec::new();

        for id in 1..=3u64 {
            let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
            raft_addrs.insert(id, rl.local_addr().unwrap());
            raft_listeners.push((id, rl));

            let rpcl = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
            chunk_servers.push((cs, cdir));
        }
        *shared_chunk_nodes.write() = chunk_infos;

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
            let wal_dir = tmp.path().join(format!("meta-wal-{id}"));
            let graft =
                GraftServer::start_with_state_machine(cfg, wal_dir, rl, raft_addrs.clone(), |_| {
                    Box::new(FsMetadataStateMachine::new())
                })
                .unwrap();
            let rpc =
                MetaRpcServer::from_listener(rpcl, graft, shared_chunk_nodes.clone()).unwrap();
            meta_addrs.push((id, rpc.local_addr()));
            meta_servers.push(rpc);
        }

        // Wait for Raft leader on group 1.
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let mut has_leader = false;
            for ms in &meta_servers {
                if ms.graft_server().lock().await.group_role(1) == Some(Role::Leader) {
                    has_leader = true;
                    break;
                }
            }
            if has_leader {
                break;
            }
        }

        let coordinator = Arc::new(ClusterCoordinator::new(
            shared_chunk_nodes.clone(),
            meta_addrs.iter().map(|(_, a)| *a).collect(),
            rf,
            Duration::from_nanos(0),
        ));

        Self {
            _tmp: tmp,
            meta_servers,
            meta_addrs,
            chunk_servers,
            shared_chunk_nodes,
            coordinator,
        }
    }

    fn client(
        &self,
        rf: usize,
        chunk_size: usize,
    ) -> GraftFsClient<TcpMetaTransport, TcpChunkTransport> {
        let meta = Arc::new(TcpMetaTransport::new(self.meta_addrs.clone()));
        let chunk = Arc::new(TcpChunkTransport::new());
        ClientBuilder::new()
            .replication_factor(rf)
            .chunk_size(chunk_size)
            .hedge_delay(Duration::from_millis(15))
            .cache_ttl(Duration::from_millis(200))
            .build(meta, chunk)
    }

    async fn shutdown(self) {
        self.coordinator.stop();
        for ms in &self.meta_servers {
            ms.stop();
            ms.graft_server().lock().await.stop();
        }
        for (cs, _) in &self.chunk_servers {
            cs.stop();
        }
    }
}

#[tokio::test]
async fn test_e2e_inline_chunked_subblock_cow_and_snapshots() {
    let cluster = TestCluster::start(3, 3).await;
    let client = cluster.client(3, 256 * 1024);

    client.mkdir_all("/projects/alpha").await.unwrap();

    // 1. Small inline file (<= 64 KiB).
    let small = b"GraftFS inline configuration file".to_vec();
    let s_inode = client
        .write_file("/projects/alpha/config.toml", &small)
        .await
        .unwrap();
    assert!(s_inode.inline_data.is_some());
    assert_eq!(
        client
            .read_file("/projects/alpha/config.toml")
            .await
            .unwrap(),
        small
    );

    // 2. Multi-chunk large file (700 KiB across three 256 KiB chunks).
    let mut big = vec![0u8; 700 * 1024];
    for (i, b) in big.iter_mut().enumerate() {
        *b = ((i * 17 + (i >> 9)) & 0xFF) as u8;
    }
    let b_inode = client
        .write_file("/projects/alpha/dataset.bin", &big)
        .await
        .unwrap();
    assert!(b_inode.inline_data.is_none());
    assert_eq!(
        client
            .read_file("/projects/alpha/dataset.bin")
            .await
            .unwrap(),
        big
    );

    // Sub-block random range read spanning chunk boundaries.
    let slice = client
        .read_range("/projects/alpha/dataset.bin", 250 * 1024, 20 * 1024)
        .await
        .unwrap();
    assert_eq!(slice, &big[250 * 1024..270 * 1024]);

    // 3. O(1) CoW clone + directory snapshot, then overwrite original without affecting clones.
    client
        .cow_clone(
            "/projects/alpha/dataset.bin",
            "/projects/alpha/dataset_clone.bin",
        )
        .await
        .unwrap();
    client
        .snapshot_dir("/projects/alpha", "/projects/alpha_snap_v1")
        .await
        .unwrap();

    let updated = vec![0xEEu8; 300 * 1024];
    client
        .write_file("/projects/alpha/dataset.bin", &updated)
        .await
        .unwrap();
    assert_eq!(
        client
            .read_file("/projects/alpha/dataset.bin")
            .await
            .unwrap(),
        updated
    );
    assert_eq!(
        client
            .read_file("/projects/alpha/dataset_clone.bin")
            .await
            .unwrap(),
        big
    );
    assert_eq!(
        client
            .read_file("/projects/alpha_snap_v1/dataset.bin")
            .await
            .unwrap(),
        big
    );

    cluster.shutdown().await;
}

#[tokio::test]
async fn test_e2e_chunk_failure_bitrot_healing_and_epoch_gc() {
    let cluster = TestCluster::start(4, 3).await;
    let client = cluster.client(3, 128 * 1024);

    let payload: Vec<u8> = (0..(180 * 1024)).map(|i| (i % 251) as u8).collect();
    let inode = client.write_file("/important.bin", &payload).await.unwrap();

    // Locate the chunk digest & its 3 replicas.
    let meta_transport = TcpMetaTransport::new(cluster.meta_addrs.clone());
    let extents = match graftfs_client::MetadataTransport::send_read(
        &meta_transport,
        1,
        ReadMode::Linearizable,
        MetaReadRequest::GetExtents {
            ino: inode.ino,
            offset: 0,
            len: u64::MAX,
        },
    )
    .await
    .unwrap()
    {
        MetaReadResponse::FileExtents { extents, .. } => extents,
        other => panic!("{other:?}"),
    };
    let digest1 = extents[0].chunk_digest;
    let cm = match graftfs_client::MetadataTransport::send_read(
        &meta_transport,
        1,
        ReadMode::Linearizable,
        MetaReadRequest::GetChunkMeta(digest1),
    )
    .await
    .unwrap()
    {
        MetaReadResponse::ChunkMeta(m) => m,
        other => panic!("{other:?}"),
    };
    assert_eq!(cm.replicas.len(), 3);

    // 1. Corrupt chunk1 on replica[0]'s disk -> scrub detects & quarantines it; read still succeeds via healthy replica!
    let bad_node_id = cm.replicas[0];
    let (_, bad_dir) = cluster
        .chunk_servers
        .iter()
        .find(|(cs, _)| cs.node_id() == bad_node_id)
        .unwrap();
    let hex = digest_to_hex(&digest1);
    let chk_file = bad_dir
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(format!("{hex}.chk"));
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&chk_file)
            .unwrap();
        f.seek(SeekFrom::Start(160)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0xFF;
        f.seek(SeekFrom::Start(160)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }

    let bad_cs = &cluster
        .chunk_servers
        .iter()
        .find(|(cs, _)| cs.node_id() == bad_node_id)
        .unwrap()
        .0;
    let scrub = bad_cs.scrub_now().unwrap();
    assert_eq!(scrub.corrupt_digests, vec![digest1]);

    // Client hedged failover still reads full file accurately.
    assert_eq!(client.read_file("/important.bin").await.unwrap(), payload);

    // 2. Kill bad_node_id, run coordinator health probe + auto re-replication -> heals back to 3 replicas!
    bad_cs.stop();
    {
        let mut nodes = cluster.shared_chunk_nodes.write();
        if let Some(entry) = nodes.iter_mut().find(|n| n.node_id == bad_node_id) {
            entry.health_score = 0.0;
        }
    }
    let repaired = cluster
        .coordinator
        .repair_under_replicated_once(1)
        .await
        .unwrap();
    assert!(repaired >= 1);

    let cm_after = match graftfs_client::MetadataTransport::send_read(
        &meta_transport,
        1,
        ReadMode::Linearizable,
        MetaReadRequest::GetChunkMeta(digest1),
    )
    .await
    .unwrap()
    {
        MetaReadResponse::ChunkMeta(m) => m,
        other => panic!("{other:?}"),
    };
    assert_eq!(cm_after.replicas.len(), 3);
    assert!(!cm_after.replicas.contains(&bad_node_id));

    // 3. Epoch GC: unlink file and reap tombstones -> physical .chk files are deleted.
    client.remove_file("/important.bin").await.unwrap();
    let reaped = cluster
        .coordinator
        .run_gc_cycle_once(1, u64::MAX / 2)
        .await
        .unwrap();
    assert_eq!(reaped, 2);
    for rid in &cm_after.replicas {
        let cs = &cluster
            .chunk_servers
            .iter()
            .find(|(c, _)| c.node_id() == *rid)
            .unwrap()
            .0;
        assert!(!cs.store().contains(&digest1));
    }

    cluster.shutdown().await;
}

#[tokio::test]
async fn test_e2e_multigroup_split_and_cross_shard_2pc_rename() {
    let cluster = TestCluster::start(3, 3).await;
    let client = cluster.client(3, 256 * 1024);

    // Create /src_dir (ino=2) and /dst_dir (ino=3) on group 1.
    let src_dir = client.mkdir("/src_dir").await.unwrap();
    let dst_dir = client.mkdir("/dst_dir").await.unwrap();
    assert_eq!(src_dir.ino, 2);
    assert_eq!(dst_dir.ino, 3);

    // Snapshot group 1 state machine from current leader and seed shard group 2 across all 3 meta nodes.
    let mut snap_bytes = None;
    for ms in &cluster.meta_servers {
        let g = ms.graft_server().lock().await;
        if g.group_role(1) == Some(Role::Leader) {
            snap_bytes = Some(g.read_state_local(1, |sm| sm.snapshot()).unwrap());
            break;
        }
    }
    let snap = snap_bytes.unwrap();

    for ms in &cluster.meta_servers {
        let id = ms.node_id().await;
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
        ms.add_shard_group_from_snapshot(2, cfg, 50, Some(&snap))
            .await
            .unwrap();
        // Split Range 0 at ino >= 3 -> group 2 owns dst_dir (ino=3), group 1 owns src_dir (ino=2).
        ms.split_range(1, 3u64.to_be_bytes().to_vec(), 2)
            .await
            .unwrap();
    }

    // Wait for group 2 leader election.
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut ready = false;
        for ms in &cluster.meta_servers {
            if ms.graft_server().lock().await.group_role(2) == Some(Role::Leader) {
                ready = true;
                break;
            }
        }
        if ready {
            break;
        }
    }

    // Write a chunked file inside /src_dir (group 1) then cross-shard rename into /dst_dir (group 2).
    let file_data: Vec<u8> = (0..(150 * 1024)).map(|i| ((i * 7) & 0xFF) as u8).collect();
    let expected_hash = compute_sha256(&file_data);
    client
        .write_file("/src_dir/cross.bin", &file_data)
        .await
        .unwrap();

    client
        .rename("/src_dir/cross.bin", "/dst_dir/moved.bin")
        .await
        .unwrap();

    assert!(client.ls("/src_dir").await.unwrap().is_empty());
    let dst_entries = client.ls("/dst_dir").await.unwrap();
    assert_eq!(dst_entries.len(), 1);
    assert_eq!(dst_entries[0].name, "moved.bin");

    let read_back = client.read_file("/dst_dir/moved.bin").await.unwrap();
    assert_eq!(compute_sha256(&read_back), expected_hash);

    // Also test follower snapshot read path against group 2.
    let follower_client = {
        let meta = Arc::new(TcpMetaTransport::new(cluster.meta_addrs.clone()));
        let chunk = Arc::new(TcpChunkTransport::new());
        ClientBuilder::new()
            .read_mode(ReadMode::FollowerSnapshot(0))
            .build(meta, chunk)
    };
    let listed_follower = follower_client.ls("/dst_dir").await.unwrap();
    assert_eq!(listed_follower.len(), 1);

    // Suppress unused import warning if MetaCommand isn't used directly here.
    let _ = std::any::type_name::<MetaCommand>();

    cluster.shutdown().await;
}
