//! Command-line interface for GraftFS operations and local dev-cluster launcher.

use clap::{Parser, Subcommand};
use graft_core::{NodeId, QuorumModel, RaftConfig};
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
    if let Commands::DevCluster { meta_base } = cli.command {
        return run_dev_cluster(meta_base).await;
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
        Commands::DevCluster { .. } => {}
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
