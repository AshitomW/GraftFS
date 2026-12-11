//! Command-line interface for GraftFS operations and local dev-cluster launcher.

use clap::{Parser, Subcommand};
use graft_core::{NodeId, QuorumModel, RaftConfig};
use graft_multigroup::GroupId;
use graft_node::GraftServer;
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_client::{GraftFsClient, TcpChunkTransport, TcpMetaTransport};
use graftfs_cluster::{ClusterCoordinator, MetaRpcServer};
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{ChunkNodeInfo, FsError, FsResult};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "graftfs",
    version,
    about = "GraftFS Distributed File System CLI"
)]
struct Cli {
    /// Comma-separated metadata endpoints in `<node_id>=<host:port>` or `<host:port>` form.
    #[arg(
        long,
        default_value = "1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"
    )]
    meta: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Create a directory (with -p behavior).
    Mkdir { path: String },
    /// List directory contents.
    Ls {
        #[arg(default_value = "/")]
        path: String,
    },
    /// Display inode metadata for a path.
    Stat { path: String },
    /// Upload a local file to GraftFS.
    Put { local: PathBuf, remote: String },
    /// Download a GraftFS file to local disk.
    Get { remote: String, local: PathBuf },
    /// Remove a file.
    Rm { path: String },
    /// Rename or move a file or directory.
    Mv { src: String, dst: String },
    /// Perform an O(1) copy-on-write clone.
    Clone { src: String, dst: String },
    /// Perform an O(1) directory snapshot.
    Snap { src: String, dst: String },
    /// Launch a local 3-meta + 3-chunk cluster for interactive testing.
    DevCluster {
        #[arg(long, default_value = "127.0.0.1:7101")]
        meta_base: SocketAddr,
    },
    /// Run a standalone GraftFS metadata Raft node daemon.
    MetaNode {
        /// Unique numeric node identifier matching an entry in `--peers`.
        #[arg(long)]
        id: NodeId,
        /// Listen address for internal Graft consensus TCP traffic.
        #[arg(long)]
        raft_addr: SocketAddr,
        /// Listen address for external client/coordinator Metadata RPC traffic.
        #[arg(long)]
        rpc_addr: SocketAddr,
        /// Comma-separated list of all Raft voting peers (`ID=HOST:PORT,...`).
        #[arg(long)]
        peers: String,
        /// Directory for durable segmented WAL, snapshots, and blobs.
        #[arg(long)]
        data_dir: PathBuf,
        /// Number of metadata Raft shard groups (`1..=shards`) to host.
        #[arg(long, default_value_t = 1)]
        shards: usize,
        /// Optional comma-separated chunk nodes (`ID=HOST:PORT@RACK/ZONE,...`).
        #[arg(long)]
        chunk_nodes: Option<String>,
        /// Optional comma-separated metadata RPC peer addresses (`HOST:PORT,...`) for coordinator loops.
        #[arg(long)]
        meta_rpc_peers: Option<String>,
        /// Run background chunk healing & epoch GC coordinator on this node.
        #[arg(long, default_value_t = false)]
        coordinator: bool,
        /// Applied entries between automatic Raft snapshots.
        #[arg(long, default_value_t = 500)]
        snapshot_interval: u64,
        /// Default chunk replication factor for coordinator healing.
        #[arg(long, default_value_t = 3)]
        replication_factor: usize,
        /// Tombstone GC grace window in seconds.
        #[arg(long, default_value_t = 30)]
        gc_grace_secs: u64,
    },
    /// Run a standalone GraftFS chunk storage server daemon.
    ChunkNode {
        /// Unique numeric chunk node identifier.
        #[arg(long)]
        id: u64,
        /// Listen address for Chunk TCP RPC traffic.
        #[arg(long)]
        listen: SocketAddr,
        /// Directory for durable content-addressed chunk containers.
        #[arg(long)]
        data_dir: PathBuf,
    },
}

fn parse_chunk_nodes(spec: &str) -> FsResult<Vec<ChunkNodeInfo>> {
    let mut out = Vec::new();
    for item in spec.split(',').filter(|s| !s.is_empty()) {
        let (left, rack, zone) = if let Some((l, loc)) = item.split_once('@') {
            if let Some((r, z)) = loc.split_once('/') {
                (l, r.to_string(), z.to_string())
            } else {
                (l, loc.to_string(), "zone-0".to_string())
            }
        } else {
            (item, "rack-0".to_string(), "zone-0".to_string())
        };
        let (id_str, addr_str) = left.split_once('=').ok_or_else(|| {
            FsError::InvalidArgument(format!(
                "invalid chunk node spec '{item}'; expected ID=ADDR"
            ))
        })?;
        let node_id: u64 = id_str
            .parse()
            .map_err(|_| FsError::InvalidArgument(format!("invalid chunk id: {id_str}")))?;
        let addr: SocketAddr = addr_str
            .parse()
            .map_err(|_| FsError::InvalidArgument(format!("invalid chunk addr: {addr_str}")))?;
        out.push(ChunkNodeInfo {
            node_id,
            addr,
            rack,
            zone,
            free_bytes: 100 * 1024 * 1024 * 1024,
            health_score: 1.0,
            last_seen_ms: 0,
        });
    }
    Ok(out)
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn balanced_shard_config(node_id: NodeId, sorted_peers: &[NodeId], gid: GroupId) -> RaftConfig {
    let preferred_idx = ((gid as usize).saturating_sub(1)) % sorted_peers.len().max(1);
    let preferred_leader = sorted_peers[preferred_idx];
    let election_tick = if node_id == preferred_leader { 6 } else { 15 };
    RaftConfig {
        id: node_id,
        peers: sorted_peers.to_vec(),
        learners: Vec::new(),
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick,
        heartbeat_tick: 1,
        pre_vote_enabled: true,
        check_quorum: true,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_meta_node(
    id: NodeId,
    raft_addr: SocketAddr,
    rpc_addr: SocketAddr,
    peers_spec: &str,
    data_dir: PathBuf,
    shards: usize,
    chunk_nodes_spec: Option<String>,
    meta_rpc_peers: Option<String>,
    coordinator_enabled: bool,
    snapshot_interval: u64,
    replication_factor: usize,
    gc_grace_secs: u64,
) -> FsResult<()> {
    let parsed_peers = parse_meta_endpoints(peers_spec)?;
    if parsed_peers.is_empty() {
        return Err(FsError::InvalidArgument(
            "peers list cannot be empty".into(),
        ));
    }
    let mut raft_addrs: HashMap<NodeId, SocketAddr> = HashMap::new();
    let mut sorted_peers = Vec::with_capacity(parsed_peers.len());
    for (pid, addr) in parsed_peers {
        raft_addrs.insert(pid, addr);
        sorted_peers.push(pid);
    }
    sorted_peers.sort_unstable();
    if let std::collections::hash_map::Entry::Vacant(e) = raft_addrs.entry(id) {
        e.insert(raft_addr);
        sorted_peers.push(id);
        sorted_peers.sort_unstable();
    }

    std::fs::create_dir_all(&data_dir)?;
    let raft_listener = TcpListener::bind(raft_addr).await?;
    let rpc_listener = TcpListener::bind(rpc_addr).await?;

    let chunk_infos = match chunk_nodes_spec {
        Some(spec) => parse_chunk_nodes(&spec)?,
        None => Vec::new(),
    };
    let shared_chunk_nodes = Arc::new(RwLock::new(chunk_infos));

    let graft = GraftServer::start_with_state_machine(
        balanced_shard_config(id, &sorted_peers, 1),
        &data_dir,
        raft_listener,
        raft_addrs,
        |_| Box::new(FsMetadataStateMachine::new()),
    )
    .map_err(|e| FsError::Internal(e.to_string()))?;
    graft
        .lock()
        .await
        .set_snapshot_interval(snapshot_interval.max(1));

    let rpc =
        MetaRpcServer::from_listener(rpc_listener, graft.clone(), shared_chunk_nodes.clone())?;
    let shard_total = shards.max(1);
    for gid in 2..=(shard_total as GroupId) {
        rpc.add_shard_group(gid, balanced_shard_config(id, &sorted_peers, gid), 50)
            .await?;
    }

    let coordinator = if coordinator_enabled {
        let meta_addrs = match meta_rpc_peers {
            Some(spec) => parse_meta_endpoints(&spec)?
                .into_iter()
                .map(|(_, a)| a)
                .collect(),
            None => vec![rpc.local_addr()],
        };
        let coord = Arc::new(ClusterCoordinator::new(
            shared_chunk_nodes,
            meta_addrs,
            replication_factor,
            Duration::from_secs(gc_grace_secs),
        ));
        coord.start_background_loops(1);
        Some(coord)
    } else {
        None
    };

    info!(
        node_id = id,
        raft = %raft_addr,
        rpc = %rpc.local_addr(),
        shards = shard_total,
        coordinator = coordinator_enabled,
        "graftfs meta-node listening"
    );
    println!(
        "graftfs meta-node ready id={id} raft={raft_addr} rpc={} shards={shard_total}",
        rpc.local_addr()
    );

    wait_for_shutdown_signal().await;
    if let Some(coord) = coordinator {
        coord.stop();
    }
    rpc.stop();
    graft.lock().await.stop();
    Ok(())
}

async fn run_chunk_node(id: u64, listen: SocketAddr, data_dir: PathBuf) -> FsResult<()> {
    let store = Arc::new(DiskChunkStore::open(&data_dir)?);
    let server = ChunkServer::bind(id, listen, store).await?;
    info!(node_id = id, addr = %server.local_addr(), "graftfs chunk-node listening");
    println!(
        "graftfs chunk-node ready id={id} listen={}",
        server.local_addr()
    );

    wait_for_shutdown_signal().await;
    server.stop();
    Ok(())
}

fn parse_meta_endpoints(spec: &str) -> FsResult<Vec<(NodeId, SocketAddr)>> {
    let mut out = Vec::new();
    for (idx, item) in spec.split(',').filter(|s| !s.is_empty()).enumerate() {
        if let Some((id_str, addr_str)) = item.split_once('=') {
            let id: NodeId = id_str
                .parse()
                .map_err(|_| FsError::InvalidArgument(format!("invalid node id: {id_str}")))?;
            let addr: SocketAddr = addr_str
                .parse()
                .map_err(|_| FsError::InvalidArgument(format!("invalid addr: {addr_str}")))?;
            out.push((id, addr));
        } else {
            let addr: SocketAddr = item
                .parse()
                .map_err(|_| FsError::InvalidArgument(format!("invalid addr: {item}")))?;
            out.push(((idx + 1) as NodeId, addr));
        }
    }
    Ok(out)
}

async fn run_dev_cluster(first_meta_addr: SocketAddr) -> FsResult<()> {
    let tmp = tempfile::tempdir()?;
    let mut raft_listeners = Vec::new();
    let mut raft_addrs = HashMap::new();
    let mut rpc_listeners = Vec::new();

    for i in 0..3u64 {
        let id = i + 1;
        let rl = TcpListener::bind("127.0.0.1:0").await?;
        raft_addrs.insert(id, rl.local_addr()?);
        raft_listeners.push((id, rl));

        let rpc_port = first_meta_addr.port().saturating_add(i as u16);
        let rpc_addr = SocketAddr::new(first_meta_addr.ip(), rpc_port);
        let rpcl = TcpListener::bind(rpc_addr).await?;
        rpc_listeners.push(rpcl);
    }

    let shared_chunk_nodes = Arc::new(RwLock::new(Vec::new()));
    let mut chunk_servers = Vec::new();
    let mut chunk_infos = Vec::new();

    for i in 0..3u64 {
        let cid = i + 101;
        let store = Arc::new(DiskChunkStore::open(
            tmp.path().join(format!("chunk-{cid}")),
        )?);
        let cs = ChunkServer::bind(
            cid,
            "127.0.0.1:0"
                .parse()
                .map_err(|e| FsError::InvalidArgument(format!("{e}")))?,
            store,
        )
        .await?;
        chunk_infos.push(ChunkNodeInfo {
            node_id: cid,
            addr: cs.local_addr(),
            rack: format!("rack-{i}"),
            zone: format!("zone-{i}"),
            free_bytes: 10 * 1024 * 1024 * 1024,
            health_score: 1.0,
            last_seen_ms: 0,
        });
        chunk_servers.push(cs);
    }
    *shared_chunk_nodes.write() = chunk_infos;

    let mut meta_servers = Vec::new();
    let mut meta_ep_list = Vec::new();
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
            .map_err(|e| FsError::Internal(e.to_string()))?;
        let rpc = MetaRpcServer::from_listener(rpcl, graft, shared_chunk_nodes.clone())?;
        meta_ep_list.push((id, rpc.local_addr()));
        meta_servers.push(rpc);
    }

    let meta_addrs_only: Vec<SocketAddr> = meta_ep_list.iter().map(|(_, a)| *a).collect();
    let coordinator = Arc::new(ClusterCoordinator::new(
        shared_chunk_nodes,
        meta_addrs_only,
        3,
        Duration::from_secs(5),
    ));
    coordinator.start_background_loops(1);

    let spec: Vec<String> = meta_ep_list
        .iter()
        .map(|(id, a)| format!("{id}={a}"))
        .collect();
    println!(
        "GraftFS dev-cluster running. Use: --meta {}",
        spec.join(",")
    );
    println!("Press Ctrl+C to shut down.");

    let _ = tokio::signal::ctrl_c().await;
    coordinator.stop();
    for ms in &meta_servers {
        ms.stop();
        ms.graft_server().lock().await.stop();
    }
    for cs in &chunk_servers {
        cs.stop();
    }
    Ok(())
}

async fn run() -> FsResult<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::DevCluster { meta_base } => return run_dev_cluster(meta_base).await,
        Commands::MetaNode {
            id,
            raft_addr,
            rpc_addr,
            peers,
            data_dir,
            shards,
            chunk_nodes,
            meta_rpc_peers,
            coordinator,
            snapshot_interval,
            replication_factor,
            gc_grace_secs,
        } => {
            return run_meta_node(
                id,
                raft_addr,
                rpc_addr,
                &peers,
                data_dir,
                shards,
                chunk_nodes,
                meta_rpc_peers,
                coordinator,
                snapshot_interval,
                replication_factor,
                gc_grace_secs,
            )
            .await;
        }
        Commands::ChunkNode {
            id,
            listen,
            data_dir,
        } => return run_chunk_node(id, listen, data_dir).await,
        _ => {}
    }

    let endpoints = parse_meta_endpoints(&cli.meta)?;
    let meta = Arc::new(TcpMetaTransport::new(endpoints));
    let chunk = Arc::new(TcpChunkTransport::new());
    let client = GraftFsClient::new(meta, chunk);

    match cli.command {
        Commands::Mkdir { path } => {
            let inode = client.mkdir_all(&path).await?;
            println!("mkdir {} -> ino={}", path, inode.ino);
        }
        Commands::Ls { path } => {
            let entries = client.ls(&path).await?;
            for e in entries {
                println!("{:?}\t{}\tino={}", e.kind, e.name, e.child_ino);
            }
        }
        Commands::Stat { path } => {
            let inode = client.stat(&path).await?;
            println!(
                "ino={} kind={:?} size={} gen={} nlink={} snap={}",
                inode.ino,
                inode.kind,
                inode.size,
                inode.generation,
                inode.nlink,
                inode.immutable_snap
            );
        }
        Commands::Put { local, remote } => {
            let data = tokio::fs::read(&local).await?;
            let inode = client.write_file(&remote, &data).await?;
            println!(
                "put {} -> {} ({} bytes, ino={}, gen={})",
                local.display(),
                remote,
                data.len(),
                inode.ino,
                inode.generation
            );
        }
        Commands::Get { remote, local } => {
            let data = client.read_file(&remote).await?;
            tokio::fs::write(&local, &data).await?;
            println!(
                "get {} -> {} ({} bytes)",
                remote,
                local.display(),
                data.len()
            );
        }
        Commands::Rm { path } => {
            client.remove_file(&path).await?;
            println!("removed {path}");
        }
        Commands::Mv { src, dst } => {
            client.rename(&src, &dst).await?;
            println!("moved {src} -> {dst}");
        }
        Commands::Clone { src, dst } => {
            let inode = client.cow_clone(&src, &dst).await?;
            println!("cloned {src} -> {dst} (ino={})", inode.ino);
        }
        Commands::Snap { src, dst } => {
            let inode = client.snapshot_dir(&src, &dst).await?;
            println!("snapshot {src} -> {dst} (ino={})", inode.ino);
        }
        Commands::DevCluster { .. } | Commands::MetaNode { .. } | Commands::ChunkNode { .. } => {}
    }
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}
