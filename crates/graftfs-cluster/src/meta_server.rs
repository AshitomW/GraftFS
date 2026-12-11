//! Binary TCP metadata RPC server fronting a Graft consensus node hosting `FsMetadataStateMachine`.

use crate::placement::{HealthAwarePlacement, PlacementStrategy};
use bytes::Bytes;
use graft_core::{NodeId, RaftConfig};
use graft_multigroup::GroupId;
use graft_node::{GraftReadHandle, GraftServer, ServerError};
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{
    ChunkNodeInfo, Frame, FsError, FsResult, MetaCommand, MetaReadResponse, MetaResponse,
    MetaWireRequest, MetaWireResponse, Opcode, ReadMode, read_frame, write_frame,
};
use parking_lot::RwLock;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};
use tracing::debug;

/// Binary RPC server exposing Graft consensus metadata groups over TCP.
pub struct MetaRpcServer {
    local_addr: SocketAddr,
    graft: Arc<Mutex<GraftServer>>,
    chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
    running: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
}

impl MetaRpcServer {
    /// Binds a metadata RPC server on `listen_addr` fronting `graft`.
    pub async fn bind(
        listen_addr: SocketAddr,
        graft: Arc<Mutex<GraftServer>>,
        chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
    ) -> FsResult<Self> {
        let listener = TcpListener::bind(listen_addr).await?;
        Self::from_listener(listener, graft, chunk_nodes)
    }

    /// Starts a metadata RPC server from a pre-bound [`TcpListener`].
    pub fn from_listener(
        listener: TcpListener,
        graft: Arc<Mutex<GraftServer>>,
        chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
    ) -> FsResult<Self> {
        let local_addr = listener.local_addr()?;
        let running = Arc::new(AtomicBool::new(true));
        let stop_notify = Arc::new(Notify::new());
        let placement: Arc<dyn PlacementStrategy> = Arc::new(HealthAwarePlacement::default());
        let rr_cursor = Arc::new(AtomicUsize::new(0));
        let read_handle: Arc<RwLock<Option<GraftReadHandle>>> = Arc::new(RwLock::new(None));

        let accept_running = running.clone();
        let accept_notify = stop_notify.clone();
        let accept_graft = graft.clone();
        let accept_nodes = chunk_nodes.clone();
        let accept_read_handle = read_handle.clone();

        tokio::spawn(async move {
            while accept_running.load(Ordering::Relaxed) {
                let accepted = tokio::select! {
                    _ = accept_notify.notified() => break,
                    res = listener.accept() => res,
                };
                match accepted {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let conn_running = accept_running.clone();
                        let conn_notify = accept_notify.clone();
                        let conn_graft = accept_graft.clone();
                        let conn_nodes = accept_nodes.clone();
                        let conn_placement = placement.clone();
                        let conn_cursor = rr_cursor.clone();
                        let conn_read_handle = accept_read_handle.clone();

                        tokio::spawn(async move {
                            while conn_running.load(Ordering::Relaxed) {
                                let frame_res = tokio::select! {
                                    _ = conn_notify.notified() => break,
                                    res = read_frame(&mut stream) => res,
                                };
                                let frame = match frame_res {
                                    Ok(f) => f,
                                    Err(_) => break,
                                };
                                let resp = Self::dispatch_frame(
                                    &conn_graft,
                                    &conn_read_handle,
                                    &conn_nodes,
                                    &*conn_placement,
                                    &conn_cursor,
                                    frame,
                                )
                                .await;
                                if write_frame(&mut stream, &resp).await.is_err() {
                                    break;
                                }
                            }
                        });
                    }
                    Err(e) => {
                        debug!("metadata RPC accept loop stopped: {e}");
                        break;
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            graft,
            chunk_nodes,
            running,
            stop_notify,
        })
    }

    async fn get_read_handle(
        graft: &Arc<Mutex<GraftServer>>,
        cache: &Arc<RwLock<Option<GraftReadHandle>>>,
    ) -> GraftReadHandle {
        if let Some(h) = cache.read().clone() {
            return h;
        }
        let h = graft.lock().await.read_handle();
        *cache.write() = Some(h.clone());
        h
    }

    async fn dispatch_frame(
        graft: &Arc<Mutex<GraftServer>>,
        read_handle_cache: &Arc<RwLock<Option<GraftReadHandle>>>,
        chunk_nodes: &Arc<RwLock<Vec<ChunkNodeInfo>>>,
        placement: &dyn PlacementStrategy,
        rr_cursor: &AtomicUsize,
        frame: Frame,
    ) -> Frame {
        let req_id = frame.header.req_id;
        let req: MetaWireRequest = match frame.decode_meta() {
            Ok(r) => r,
            Err(e) => return Self::encode_err(req_id, e),
        };

        let resp = match req {
            MetaWireRequest::Write { group_id, cmd } => {
                Self::handle_write(graft, read_handle_cache, group_id, cmd).await
            }
            MetaWireRequest::Read {
                group_id,
                mode,
                req,
            } => Self::handle_read(graft, read_handle_cache, group_id, mode, req).await,
            MetaWireRequest::AllocatePlacement {
                chunk_count,
                replication_factor,
            } => Self::handle_placement(
                chunk_nodes,
                placement,
                rr_cursor,
                chunk_count,
                replication_factor,
            ),
            MetaWireRequest::ResolveGroup { key } => {
                let g = graft.lock().await;
                let gid = g.metadata_router().find_group(&key).unwrap_or(1);
                MetaWireResponse::Group(gid)
            }
            MetaWireRequest::LeaderInfo { group_id } => {
                let g = graft.lock().await;
                MetaWireResponse::Leader(g.leader_id(group_id))
            }
            MetaWireRequest::GetChunkNodes => {
                MetaWireResponse::ChunkNodes(chunk_nodes.read().clone())
            }
            MetaWireRequest::GetShardMap => {
                let g = graft.lock().await;
                MetaWireResponse::ShardMap(g.metadata_router().ranges().to_vec())
            }
        };

        Frame::encode_typed(Opcode::MetaResp, req_id, &resp, Bytes::new())
            .unwrap_or_else(|e| Self::encode_err(req_id, e))
    }

    fn query_fs_sm(
        sm: &dyn graft_node::StateMachine,
        req: &graftfs_proto::MetaReadRequest,
    ) -> MetaReadResponse {
        sm.as_any()
            .downcast_ref::<FsMetadataStateMachine>()
            .map(|fs| fs.query(req))
            .unwrap_or_else(|| {
                MetaReadResponse::Err(FsError::Internal("unexpected state machine type".into()))
            })
    }

    async fn handle_write(
        graft: &Arc<Mutex<GraftServer>>,
        read_handle_cache: &Arc<RwLock<Option<GraftReadHandle>>>,
        group_id: GroupId,
        cmd: MetaCommand,
    ) -> MetaWireResponse {
        let bytes = match cmd.encode_raft_bytes() {
            Ok(b) => b,
            Err(e) => return MetaWireResponse::Err(e),
        };
        let handle = Self::get_read_handle(graft, read_handle_cache).await;
        let res = match handle.propose_inline_fast(group_id, bytes.clone()).await {
            Some(r) => r,
            None => GraftServer::propose_command(graft, group_id, bytes).await,
        };
        match res {
            Ok((_, resp_bytes)) => match serde_json::from_slice::<MetaResponse>(&resp_bytes) {
                Ok(r) => MetaWireResponse::Write(r),
                Err(e) => MetaWireResponse::Err(FsError::Wire(e.to_string())),
            },
            Err(err) => MetaWireResponse::Err(Self::map_server_err(err)),
        }
    }

    async fn handle_read(
        graft: &Arc<Mutex<GraftServer>>,
        read_handle_cache: &Arc<RwLock<Option<GraftReadHandle>>>,
        group_id: GroupId,
        mode: ReadMode,
        req: graftfs_proto::MetaReadRequest,
    ) -> MetaWireResponse {
        let handle = Self::get_read_handle(graft, read_handle_cache).await;
        let res = match mode {
            ReadMode::Linearizable => {
                if let Some(fast_res) =
                    handle.try_read_linearizable(group_id, |sm| Self::query_fs_sm(sm, &req))
                {
                    fast_res
                } else {
                    GraftServer::read_state_linearizable(graft, group_id, |sm| {
                        Self::query_fs_sm(sm, &req)
                    })
                    .await
                }
            }
            ReadMode::FollowerSnapshot(ts) => {
                handle.read_follower(group_id, ts, |sm| Self::query_fs_sm(sm, &req))
            }
        };

        match res {
            Ok(r) => MetaWireResponse::Read(r),
            Err(err) => MetaWireResponse::Err(Self::map_server_err(err)),
        }
    }

    fn handle_placement(
        chunk_nodes: &Arc<RwLock<Vec<ChunkNodeInfo>>>,
        placement: &dyn PlacementStrategy,
        rr_cursor: &AtomicUsize,
        chunk_count: usize,
        replication_factor: usize,
    ) -> MetaWireResponse {
        let mut nodes = chunk_nodes.read().clone();
        if nodes.is_empty() {
            return MetaWireResponse::Err(FsError::InsufficientReplicas(
                "no chunk nodes registered".into(),
            ));
        }

        let mut out = Vec::with_capacity(chunk_count);
        for _ in 0..chunk_count {
            let offset = rr_cursor.fetch_add(1, Ordering::Relaxed) % nodes.len();
            nodes.rotate_left(offset);
            match placement.select(&nodes, replication_factor, &[], 0) {
                Ok(picked) => out.push(picked),
                Err(e) => return MetaWireResponse::Err(e),
            }
        }
        MetaWireResponse::Placement(out)
    }

    fn map_server_err(err: ServerError) -> FsError {
        match err {
            ServerError::NotLeader { leader_hint } => FsError::NotLeader { leader_hint },
            ServerError::GroupNotFound(g) => FsError::GroupNotFound(g),
            ServerError::Timeout => FsError::Timeout("consensus timeout".into()),
            ServerError::ReadFailed(msg) => FsError::EpochStale(msg),
            other => FsError::Internal(other.to_string()),
        }
    }

    fn encode_err(req_id: u64, err: FsError) -> Frame {
        let resp = MetaWireResponse::Err(err);
        Frame::encode_typed(Opcode::MetaResp, req_id, &resp, Bytes::new()).unwrap_or_else(|_| {
            Frame {
                header: graftfs_proto::FrameHeader {
                    opcode: Opcode::MetaResp,
                    meta_len: 0,
                    payload_len: 0,
                    req_id,
                },
                meta: Vec::new(),
                payload: Bytes::new(),
            }
        })
    }

    /// Registers an additional metadata Raft shard group hosting `FsMetadataStateMachine`.
    pub async fn add_shard_group(
        &self,
        group_id: GroupId,
        config: RaftConfig,
        max_idle_ticks: u64,
    ) -> FsResult<()> {
        self.add_shard_group_from_snapshot(group_id, config, max_idle_ticks, None)
            .await
    }

    /// Registers an additional metadata Raft shard group seeded from an optional snapshot.
    pub async fn add_shard_group_from_snapshot(
        &self,
        group_id: GroupId,
        config: RaftConfig,
        max_idle_ticks: u64,
        snapshot_bytes: Option<&[u8]>,
    ) -> FsResult<()> {
        let mut sm = FsMetadataStateMachine::new();
        if let Some(bytes) = snapshot_bytes {
            graft_node::StateMachine::restore(&mut sm, bytes).map_err(FsError::Internal)?;
        }
        let mut guard = self.graft.lock().await;
        guard
            .add_group_with_state_machine(group_id, config, max_idle_ticks, Box::new(sm))
            .map_err(|e| FsError::Internal(e.to_string()))
    }

    /// Updates Range 0 shard routing boundaries on this node.
    pub async fn split_range(
        &self,
        group_id: GroupId,
        split_key: Vec<u8>,
        new_group_id: GroupId,
    ) -> FsResult<()> {
        let mut guard = self.graft.lock().await;
        guard
            .metadata_router_mut()
            .split(group_id, split_key, new_group_id)
            .map_err(|e| FsError::InvalidArgument(e.to_string()))
    }

    /// Updates the registered chunk nodes visible to placement requests.
    pub fn set_chunk_nodes(&self, nodes: Vec<ChunkNodeInfo>) {
        *self.chunk_nodes.write() = nodes;
    }

    /// Returns the RPC listening address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns a handle to the underlying [`GraftServer`].
    pub fn graft_server(&self) -> &Arc<Mutex<GraftServer>> {
        &self.graft
    }

    /// Returns the node ID of the underlying Graft server.
    pub async fn node_id(&self) -> NodeId {
        self.graft.lock().await.id
    }

    /// Stops the metadata RPC server (call `graft_server().lock().await.stop()` to stop Raft too).
    pub fn stop(&self) {
        self.running.store(false, Ordering::Relaxed);
        self.stop_notify.notify_waiters();
    }
}
