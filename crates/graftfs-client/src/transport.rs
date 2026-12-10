//! Generic async transport traits and pooled binary TCP implementations.

use bytes::Bytes;
use graft_core::NodeId;
use graft_multigroup::{GroupId, MetadataRouter};
use graftfs_proto::{
    ChunkDigest, ChunkNodeId, ChunkNodeInfo, ChunkWireRequest, ChunkWireResponse, Frame, FsError,
    FsResult, MetaCommand, MetaReadRequest, MetaReadResponse, MetaResponse, MetaWireRequest,
    MetaWireResponse, Opcode, ReadMode, read_frame, write_frame,
};
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

const MAX_IDLE_PER_ADDR: usize = 16;
const SHARD_MAP_TTL: Duration = Duration::from_secs(2);

/// Metadata transport abstraction (implemented by both real TCP and deterministic simulation).
pub trait MetadataTransport: Send + Sync {
    /// Sends a mutating metadata command to `group_id`.
    fn send_write(
        &self,
        group_id: GroupId,
        cmd: MetaCommand,
    ) -> impl Future<Output = FsResult<MetaResponse>> + Send;

    /// Sends a read query to `group_id` at the requested consistency level.
    fn send_read(
        &self,
        group_id: GroupId,
        mode: ReadMode,
        req: MetaReadRequest,
    ) -> impl Future<Output = FsResult<MetaReadResponse>> + Send;

    /// Allocates placement replica sets for `chunk_count` chunks.
    fn allocate_placement(
        &self,
        chunk_count: usize,
        replication_factor: usize,
    ) -> impl Future<Output = FsResult<Vec<Vec<ChunkNodeInfo>>>> + Send;

    /// Resolves which metadata group owns `key`.
    fn resolve_group(&self, key: &[u8]) -> impl Future<Output = FsResult<GroupId>> + Send;

    /// Resolves the socket address of chunk node `node_id`.
    fn resolve_chunk_node(
        &self,
        node_id: ChunkNodeId,
    ) -> impl Future<Output = FsResult<Option<SocketAddr>>> + Send;

    /// Invalidates any client-side cached shard routing map.
    fn invalidate_shard_map(&self) {}
}

/// Data-plane chunk transport abstraction (implemented by both real TCP and deterministic simulation).
pub trait ChunkTransport: Send + Sync {
    /// Uploads a chunk to `(node_id, addr)` and returns `(digest, raw_size)`.
    fn put_chunk(
        &self,
        node_id: ChunkNodeId,
        addr: SocketAddr,
        expected_digest: Option<ChunkDigest>,
        data: Bytes,
    ) -> impl Future<Output = FsResult<(ChunkDigest, u64)>> + Send;

    /// Reads full chunk or byte range `[offset, offset + len)` from `(node_id, addr)`.
    fn get_chunk(
        &self,
        node_id: ChunkNodeId,
        addr: SocketAddr,
        digest: ChunkDigest,
        offset: u64,
        len: Option<u64>,
    ) -> impl Future<Output = FsResult<Bytes>> + Send;

    /// Issues an epoch-guarded delete to `(node_id, addr)`.
    fn delete_chunk(
        &self,
        node_id: ChunkNodeId,
        addr: SocketAddr,
        digest: ChunkDigest,
        delete_epoch: u64,
        min_live_epoch: u64,
    ) -> impl Future<Output = FsResult<bool>> + Send;
}

/// Multi-connection idle TCP RPC pool (no locks held across async I/O).
struct RpcPool {
    idle: Mutex<HashMap<SocketAddr, Vec<TcpStream>>>,
    req_seq: AtomicU64,
}

impl RpcPool {
    fn new() -> Self {
        Self {
            idle: Mutex::new(HashMap::new()),
            req_seq: AtomicU64::new(1),
        }
    }

    fn next_req_id(&self) -> u64 {
        self.req_seq.fetch_add(1, Ordering::Relaxed)
    }

    async fn take_conn(&self, addr: SocketAddr) -> FsResult<TcpStream> {
        let pooled = self.idle.lock().get_mut(&addr).and_then(Vec::pop);
        if let Some(stream) = pooled {
            return Ok(stream);
        }
        let s = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
            .await
            .map_err(|_| FsError::Timeout(format!("connect {addr}")))??;
        let _ = s.set_nodelay(true);
        Ok(s)
    }

    fn put_conn(&self, addr: SocketAddr, stream: TcpStream) {
        let mut guard = self.idle.lock();
        let pool = guard.entry(addr).or_default();
        if pool.len() < MAX_IDLE_PER_ADDR {
            pool.push(stream);
        }
    }

    async fn call(&self, addr: SocketAddr, frame: &Frame) -> FsResult<Frame> {
        for attempt in 0..2 {
            let mut stream = self.take_conn(addr).await?;
            let res = tokio::time::timeout(Duration::from_secs(10), async {
                write_frame(&mut stream, frame).await?;
                read_frame(&mut stream).await
            })
            .await;

            match res {
                Ok(Ok(reply)) => {
                    self.put_conn(addr, stream);
                    return Ok(reply);
                }
                Ok(Err(e)) => {
                    if attempt == 1 {
                        return Err(e);
                    }
                }
                Err(_) => {
                    if attempt == 1 {
                        return Err(FsError::Timeout(format!("rpc timeout {addr}")));
                    }
                }
            }
        }
        Err(FsError::Io(format!("failed rpc to {addr}")))
    }
}

/// Binary TCP metadata transport with per-group leader caching and `NotLeader` redirect retries.
pub struct TcpMetaTransport {
    node_addrs: HashMap<NodeId, SocketAddr>,
    endpoints: Vec<SocketAddr>,
    cached_leaders: RwLock<HashMap<GroupId, SocketAddr>>,
    chunk_addrs: RwLock<HashMap<ChunkNodeId, SocketAddr>>,
    shard_map: RwLock<Option<(MetadataRouter, Instant)>>,
    pool: RpcPool,
}

impl TcpMetaTransport {
    /// Creates a metadata transport given known metadata node `(NodeId, SocketAddr)` pairs.
    pub fn new(nodes: Vec<(NodeId, SocketAddr)>) -> Self {
        let mut node_addrs = HashMap::new();
        let mut endpoints = Vec::with_capacity(nodes.len());
        for (id, addr) in nodes {
            node_addrs.insert(id, addr);
            endpoints.push(addr);
        }
        Self {
            node_addrs,
            endpoints,
            cached_leaders: RwLock::new(HashMap::new()),
            chunk_addrs: RwLock::new(HashMap::new()),
            shard_map: RwLock::new(None),
            pool: RpcPool::new(),
        }
    }

    fn request_group_id(req: &MetaWireRequest) -> GroupId {
        match req {
            MetaWireRequest::Write { group_id, .. }
            | MetaWireRequest::Read { group_id, .. }
            | MetaWireRequest::LeaderInfo { group_id } => *group_id,
            _ => 1,
        }
    }

    async fn call_with_redirect(
        &self,
        opcode: Opcode,
        req: &MetaWireRequest,
    ) -> FsResult<MetaWireResponse> {
        if self.endpoints.is_empty() {
            return Err(FsError::InvalidArgument(
                "no metadata endpoints configured".into(),
            ));
        }

        let gid = Self::request_group_id(req);
        let mut last_err = FsError::NotLeader { leader_hint: None };

        for attempt in 0..16 {
            let mut candidates = Vec::with_capacity(self.endpoints.len() + 1);
            if let Some(cached) = self.cached_leaders.read().get(&gid).copied() {
                candidates.push(cached);
            }
            for &ep in &self.endpoints {
                if !candidates.contains(&ep) {
                    candidates.push(ep);
                }
            }

            let mut idx = 0usize;
            while idx < candidates.len() {
                let addr = candidates[idx];
                let frame =
                    Frame::encode_typed(opcode, self.pool.next_req_id(), req, Bytes::new())?;
                match self.pool.call(addr, &frame).await {
                    Ok(resp_frame) => {
                        let resp: MetaWireResponse = resp_frame.decode_meta()?;
                        match &resp {
                            MetaWireResponse::Err(FsError::NotLeader { leader_hint }) => {
                                if let Some(hint_id) = leader_hint
                                    && let Some(&hint_addr) = self.node_addrs.get(hint_id)
                                {
                                    self.cached_leaders.write().insert(gid, hint_addr);
                                    if hint_addr != addr
                                        && !candidates[idx + 1..].contains(&hint_addr)
                                    {
                                        candidates.insert(idx + 1, hint_addr);
                                    }
                                } else {
                                    self.cached_leaders.write().remove(&gid);
                                }
                                last_err = FsError::NotLeader {
                                    leader_hint: *leader_hint,
                                };
                            }
                            MetaWireResponse::Err(e) if e.is_retryable() => {
                                last_err = e.clone();
                            }
                            MetaWireResponse::Err(e) => return Err(e.clone()),
                            _ => {
                                self.cached_leaders.write().insert(gid, addr);
                                return Ok(resp);
                            }
                        }
                    }
                    Err(e) => {
                        if self.cached_leaders.read().get(&gid).copied() == Some(addr) {
                            self.cached_leaders.write().remove(&gid);
                        }
                        last_err = e;
                    }
                }
                idx += 1;
            }

            let backoff = Duration::from_millis(15 * (attempt + 1).min(6) as u64);
            tokio::time::sleep(backoff).await;
        }

        Err(last_err)
    }

    async fn refresh_chunk_nodes(&self) -> FsResult<()> {
        let resp = self
            .call_with_redirect(Opcode::MetaRead, &MetaWireRequest::GetChunkNodes)
            .await?;
        if let MetaWireResponse::ChunkNodes(nodes) = resp {
            let mut map = self.chunk_addrs.write();
            for n in nodes {
                map.insert(n.node_id, n.addr);
            }
        }
        Ok(())
    }
}

impl MetadataTransport for TcpMetaTransport {
    async fn send_write(&self, group_id: GroupId, cmd: MetaCommand) -> FsResult<MetaResponse> {
        let resp = self
            .call_with_redirect(Opcode::MetaWrite, &MetaWireRequest::Write { group_id, cmd })
            .await?;
        match resp {
            MetaWireResponse::Write(r) => Ok(r),
            MetaWireResponse::Err(e) => Err(e),
            other => Err(FsError::Wire(format!(
                "unexpected write response: {other:?}"
            ))),
        }
    }

    async fn send_read(
        &self,
        group_id: GroupId,
        mode: ReadMode,
        req: MetaReadRequest,
    ) -> FsResult<MetaReadResponse> {
        let resp = self
            .call_with_redirect(
                Opcode::MetaRead,
                &MetaWireRequest::Read {
                    group_id,
                    mode,
                    req,
                },
            )
            .await?;
        match resp {
            MetaWireResponse::Read(r) => Ok(r),
            MetaWireResponse::Err(e) => Err(e),
            other => Err(FsError::Wire(format!(
                "unexpected read response: {other:?}"
            ))),
        }
    }

    async fn allocate_placement(
        &self,
        chunk_count: usize,
        replication_factor: usize,
    ) -> FsResult<Vec<Vec<ChunkNodeInfo>>> {
        let resp = self
            .call_with_redirect(
                Opcode::MetaRead,
                &MetaWireRequest::AllocatePlacement {
                    chunk_count,
                    replication_factor,
                },
            )
            .await?;
        match resp {
            MetaWireResponse::Placement(sets) => {
                let mut map = self.chunk_addrs.write();
                for set in &sets {
                    for n in set {
                        map.insert(n.node_id, n.addr);
                    }
                }
                Ok(sets)
            }
            MetaWireResponse::Err(e) => Err(e),
            other => Err(FsError::Wire(format!(
                "unexpected placement response: {other:?}"
            ))),
        }
    }

    fn invalidate_shard_map(&self) {
        *self.shard_map.write() = None;
    }

    async fn resolve_group(&self, key: &[u8]) -> FsResult<GroupId> {
        if let Some((router, fetched_at)) = &*self.shard_map.read()
            && fetched_at.elapsed() <= SHARD_MAP_TTL
        {
            return Ok(router.find_group(key).unwrap_or(1));
        }

        let resp = self
            .call_with_redirect(Opcode::MetaRead, &MetaWireRequest::GetShardMap)
            .await?;
        match resp {
            MetaWireResponse::ShardMap(ranges) => {
                let router = MetadataRouter::from_ranges(ranges);
                let gid = router.find_group(key).unwrap_or(1);
                *self.shard_map.write() = Some((router, Instant::now()));
                Ok(gid)
            }
            MetaWireResponse::Err(e) => Err(e),
            _ => {
                let fallback = self
                    .call_with_redirect(
                        Opcode::MetaRead,
                        &MetaWireRequest::ResolveGroup { key: key.to_vec() },
                    )
                    .await?;
                match fallback {
                    MetaWireResponse::Group(gid) => Ok(gid),
                    MetaWireResponse::Err(e) => Err(e),
                    other => Err(FsError::Wire(format!(
                        "unexpected group response: {other:?}"
                    ))),
                }
            }
        }
    }

    async fn resolve_chunk_node(&self, node_id: ChunkNodeId) -> FsResult<Option<SocketAddr>> {
        if let Some(addr) = self.chunk_addrs.read().get(&node_id).copied() {
            return Ok(Some(addr));
        }
        self.refresh_chunk_nodes().await?;
        Ok(self.chunk_addrs.read().get(&node_id).copied())
    }
}

/// Binary TCP data-plane transport using connection pooling.
pub struct TcpChunkTransport {
    pool: RpcPool,
}

impl Default for TcpChunkTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl TcpChunkTransport {
    /// Creates a new pooled binary chunk transport.
    pub fn new() -> Self {
        Self {
            pool: RpcPool::new(),
        }
    }
}

impl ChunkTransport for TcpChunkTransport {
    async fn put_chunk(
        &self,
        _node_id: ChunkNodeId,
        addr: SocketAddr,
        expected_digest: Option<ChunkDigest>,
        data: Bytes,
    ) -> FsResult<(ChunkDigest, u64)> {
        let frame = Frame::encode_typed(
            Opcode::ChunkPut,
            self.pool.next_req_id(),
            &ChunkWireRequest::Put { expected_digest },
            data,
        )?;
        let reply = self.pool.call(addr, &frame).await?;
        match reply.decode_meta::<ChunkWireResponse>()? {
            ChunkWireResponse::PutOk { digest, raw_size } => Ok((digest, raw_size)),
            ChunkWireResponse::Err(e) => Err(e),
            other => Err(FsError::Wire(format!("unexpected put response: {other:?}"))),
        }
    }

    async fn get_chunk(
        &self,
        _node_id: ChunkNodeId,
        addr: SocketAddr,
        digest: ChunkDigest,
        offset: u64,
        len: Option<u64>,
    ) -> FsResult<Bytes> {
        let frame = Frame::encode_typed(
            Opcode::ChunkGet,
            self.pool.next_req_id(),
            &ChunkWireRequest::Get {
                digest,
                offset,
                len,
            },
            Bytes::new(),
        )?;
        let reply = self.pool.call(addr, &frame).await?;
        match reply.decode_meta::<ChunkWireResponse>()? {
            ChunkWireResponse::GetOk { .. } => Ok(reply.payload),
            ChunkWireResponse::Err(e) => Err(e),
            other => Err(FsError::Wire(format!("unexpected get response: {other:?}"))),
        }
    }

    async fn delete_chunk(
        &self,
        _node_id: ChunkNodeId,
        addr: SocketAddr,
        digest: ChunkDigest,
        delete_epoch: u64,
        min_live_epoch: u64,
    ) -> FsResult<bool> {
        let frame = Frame::encode_typed(
            Opcode::ChunkDelete,
            self.pool.next_req_id(),
            &ChunkWireRequest::Delete {
                digest,
                delete_epoch,
                min_live_epoch,
            },
            Bytes::new(),
        )?;
        let reply = self.pool.call(addr, &frame).await?;
        match reply.decode_meta::<ChunkWireResponse>()? {
            ChunkWireResponse::DeleteOk { deleted } => Ok(deleted),
            ChunkWireResponse::Err(e) => Err(e),
            other => Err(FsError::Wire(format!(
                "unexpected delete response: {other:?}"
            ))),
        }
    }
}
