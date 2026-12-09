//! Cluster coordinator handling chunk health probing, auto re-replication, and two-phase epoch GC.

use crate::placement::{HealthAwarePlacement, PlacementStrategy};
use crate::worker::spawn_periodic_loop;
use bytes::Bytes;
use graft_multigroup::GroupId;
use graftfs_proto::{
    ChunkNodeId, ChunkNodeInfo, ChunkWireRequest, ChunkWireResponse, Frame, FsError, FsResult,
    MetaCommand, MetaReadRequest, MetaReadResponse, MetaResponse, MetaWireRequest,
    MetaWireResponse, Opcode, ReadMode, read_frame, write_frame,
};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tracing::{debug, warn};

/// Cluster self-healing coordinator managing placement, re-replication, and epoch GC.
pub struct ClusterCoordinator {
    chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
    meta_endpoints: Arc<RwLock<Vec<SocketAddr>>>,
    placement: HealthAwarePlacement,
    replication_factor: usize,
    gc_grace_ns: u64,
    req_seq: AtomicU64,
    running: Arc<AtomicBool>,
}

impl ClusterCoordinator {
    /// Creates a new cluster coordinator.
    pub fn new(
        chunk_nodes: Arc<RwLock<Vec<ChunkNodeInfo>>>,
        meta_endpoints: Vec<SocketAddr>,
        replication_factor: usize,
        gc_grace: Duration,
    ) -> Self {
        Self {
            chunk_nodes,
            meta_endpoints: Arc::new(RwLock::new(meta_endpoints)),
            placement: HealthAwarePlacement::default(),
            replication_factor: replication_factor.max(1),
            gc_grace_ns: gc_grace.as_nanos() as u64,
            req_seq: AtomicU64::new(1),
            running: Arc::new(AtomicBool::new(true)),
        }
    }

    fn next_req_id(&self) -> u64 {
        self.req_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Replaces the tracked chunk-node directory.
    pub fn set_chunk_nodes(&self, nodes: Vec<ChunkNodeInfo>) {
        *self.chunk_nodes.write() = nodes;
    }

    /// Returns a snapshot of registered chunk nodes.
    pub fn chunk_nodes(&self) -> Vec<ChunkNodeInfo> {
        self.chunk_nodes.read().clone()
    }

    /// Sends a single binary RPC frame to `addr` with a bounded timeout.
    async fn rpc_call(addr: SocketAddr, frame: &Frame) -> FsResult<Frame> {
        let connect_fut = TcpStream::connect(addr);
        let mut stream = tokio::time::timeout(Duration::from_secs(2), connect_fut)
            .await
            .map_err(|_| FsError::Timeout(format!("connect {addr}")))??;
        let _ = stream.set_nodelay(true);
        tokio::time::timeout(Duration::from_secs(5), async {
            write_frame(&mut stream, frame).await?;
            read_frame(&mut stream).await
        })
        .await
        .map_err(|_| FsError::Timeout(format!("rpc {addr}")))?
    }

    async fn chunk_rpc(
        &self,
        addr: SocketAddr,
        opcode: Opcode,
        req: &ChunkWireRequest,
        payload: Bytes,
    ) -> FsResult<(ChunkWireResponse, Bytes)> {
        let frame = Frame::encode_typed(opcode, self.next_req_id(), req, payload)?;
        let resp_frame = Self::rpc_call(addr, &frame).await?;
        let resp: ChunkWireResponse = resp_frame.decode_meta()?;
        if let ChunkWireResponse::Err(err) = resp {
            return Err(err);
        }
        Ok((resp, resp_frame.payload))
    }

    async fn meta_rpc(&self, opcode: Opcode, req: &MetaWireRequest) -> FsResult<MetaWireResponse> {
        let endpoints = self.meta_endpoints.read().clone();
        let mut last_err = FsError::NotLeader { leader_hint: None };

        for _attempt in 0..3 {
            for &addr in &endpoints {
                let frame = Frame::encode_typed(opcode, self.next_req_id(), req, Bytes::new())?;
                match Self::rpc_call(addr, &frame).await {
                    Ok(resp_frame) => {
                        let resp: MetaWireResponse = resp_frame.decode_meta()?;
                        match &resp {
                            MetaWireResponse::Err(FsError::NotLeader { .. }) => {
                                last_err = FsError::NotLeader { leader_hint: None };
                            }
                            MetaWireResponse::Err(e) => return Err(e.clone()),
                            _ => return Ok(resp),
                        }
                    }
                    Err(e) => last_err = e,
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(last_err)
    }

    /// Probes all registered chunk nodes with `HealthPing`, updating health scores and free space.
    pub async fn probe_chunk_nodes(&self) {
        let snapshot = self.chunk_nodes.read().clone();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let mut updated = Vec::with_capacity(snapshot.len());
        for mut node in snapshot {
            match self
                .chunk_rpc(
                    node.addr,
                    Opcode::HealthPing,
                    &ChunkWireRequest::HealthPing,
                    Bytes::new(),
                )
                .await
            {
                Ok((
                    ChunkWireResponse::HealthOk {
                        health_score,
                        free_bytes,
                        ..
                    },
                    _,
                )) => {
                    node.health_score = health_score;
                    node.free_bytes = free_bytes;
                    node.last_seen_ms = now_ms;
                }
                Ok(_) | Err(_) => {
                    node.health_score = 0.0;
                }
            }
            updated.push(node);
        }
        *self.chunk_nodes.write() = updated;
    }

    /// Detects under-replicated chunks on `group_id` and copies replicas to healthy replacement nodes.
    pub async fn repair_under_replicated_once(&self, group_id: GroupId) -> FsResult<usize> {
        let nodes = self.chunk_nodes.read().clone();
        let node_map: HashMap<ChunkNodeId, ChunkNodeInfo> =
            nodes.iter().map(|n| (n.node_id, n.clone())).collect();
        let healthy_ids: HashSet<ChunkNodeId> = nodes
            .iter()
            .filter(|n| n.health_score >= self.placement.min_health_score)
            .map(|n| n.node_id)
            .collect();

        let resp = self
            .meta_rpc(
                Opcode::MetaRead,
                &MetaWireRequest::Read {
                    group_id,
                    mode: ReadMode::Linearizable,
                    req: MetaReadRequest::ListUnderReplicated {
                        replication_factor: self.replication_factor,
                        healthy_nodes: Some(healthy_ids.iter().copied().collect()),
                    },
                },
            )
            .await?;

        let under_replicated = match resp {
            MetaWireResponse::Read(MetaReadResponse::UnderReplicated(list)) => list,
            MetaWireResponse::Read(MetaReadResponse::Err(e)) => return Err(e),
            _ => return Ok(0),
        };

        if under_replicated.is_empty() {
            return Ok(0);
        }

        let mut repaired = 0usize;
        for (digest, meta) in under_replicated {
            let live_replicas: Vec<ChunkNodeId> = meta
                .replicas
                .iter()
                .copied()
                .filter(|id| healthy_ids.contains(id))
                .collect();

            if live_replicas.len() >= self.replication_factor {
                continue;
            }
            let Some(&src_id) = live_replicas.first() else {
                warn!("cannot repair chunk {digest:?}: 0 healthy replicas available");
                continue;
            };
            let Some(src_node) = node_map.get(&src_id) else {
                continue;
            };

            let Ok((_, raw_bytes)) = self
                .chunk_rpc(
                    src_node.addr,
                    Opcode::ChunkGet,
                    &ChunkWireRequest::Get {
                        digest,
                        offset: 0,
                        len: None,
                    },
                    Bytes::new(),
                )
                .await
            else {
                continue;
            };

            let missing = self.replication_factor - live_replicas.len();
            let targets = match self.placement.select(&nodes, missing, &live_replicas, 0) {
                Ok(t) => t,
                Err(_) => continue,
            };

            let mut new_replicas = live_replicas;
            for target in targets {
                if self
                    .chunk_rpc(
                        target.addr,
                        Opcode::ChunkPut,
                        &ChunkWireRequest::Put {
                            expected_digest: Some(digest),
                        },
                        raw_bytes.clone(),
                    )
                    .await
                    .is_ok()
                {
                    new_replicas.push(target.node_id);
                }
            }

            if new_replicas != meta.replicas {
                let _ = self
                    .meta_rpc(
                        Opcode::MetaWrite,
                        &MetaWireRequest::Write {
                            group_id,
                            cmd: MetaCommand::UpdateChunkReplicas {
                                digest,
                                replicas: new_replicas,
                            },
                        },
                    )
                    .await?;
                repaired += 1;
            }
        }
        Ok(repaired)
    }

    /// Executes one two-phase epoch GC cycle on `group_id`:
    /// advance epoch -> query expired tombstones -> epoch-guarded chunk delete -> reap metadata.
    pub async fn run_gc_cycle_once(&self, group_id: GroupId, now_ns: u64) -> FsResult<usize> {
        let epoch_resp = self
            .meta_rpc(
                Opcode::MetaWrite,
                &MetaWireRequest::Write {
                    group_id,
                    cmd: MetaCommand::AdvanceGcEpoch,
                },
            )
            .await?;

        let current_epoch = match epoch_resp {
            MetaWireResponse::Write(MetaResponse::GcEpoch(e)) => e,
            MetaWireResponse::Write(MetaResponse::Err(e)) => return Err(e),
            _ => return Ok(0),
        };

        let tomb_resp = self
            .meta_rpc(
                Opcode::MetaRead,
                &MetaWireRequest::Read {
                    group_id,
                    mode: ReadMode::Linearizable,
                    req: MetaReadRequest::ListReapableTombstones {
                        current_epoch,
                        min_age_ns: self.gc_grace_ns,
                        now_ns,
                    },
                },
            )
            .await?;

        let tombstones = match tomb_resp {
            MetaWireResponse::Read(MetaReadResponse::ReapableTombstones(list)) => list,
            MetaWireResponse::Read(MetaReadResponse::Err(e)) => return Err(e),
            _ => return Ok(0),
        };

        if tombstones.is_empty() {
            return Ok(0);
        }

        let nodes = self.chunk_nodes.read().clone();
        let node_map: HashMap<ChunkNodeId, SocketAddr> =
            nodes.iter().map(|n| (n.node_id, n.addr)).collect();

        let mut reaped_digests = Vec::new();
        for tomb in tombstones {
            let mut all_ok = true;
            for rid in tomb.replicas {
                if let Some(&addr) = node_map.get(&rid)
                    && self
                        .chunk_rpc(
                            addr,
                            Opcode::ChunkDelete,
                            &ChunkWireRequest::Delete {
                                digest: tomb.digest,
                                delete_epoch: current_epoch,
                                min_live_epoch: tomb.epoch.saturating_add(1),
                            },
                            Bytes::new(),
                        )
                        .await
                        .is_err()
                {
                    all_ok = false;
                }
            }
            if all_ok {
                reaped_digests.push(tomb.digest);
            }
        }

        if reaped_digests.is_empty() {
            return Ok(0);
        }

        let reap_resp = self
            .meta_rpc(
                Opcode::MetaWrite,
                &MetaWireRequest::Write {
                    group_id,
                    cmd: MetaCommand::ReapGcTombstones {
                        digests: reaped_digests,
                    },
                },
            )
            .await?;

        match reap_resp {
            MetaWireResponse::Write(MetaResponse::Reaped(n)) => Ok(n),
            MetaWireResponse::Write(MetaResponse::Err(e)) => Err(e),
            _ => Ok(0),
        }
    }

    /// Starts periodic background probing, re-replication, and GC loops for `group_id`.
    pub fn start_background_loops(self: &Arc<Self>, group_id: GroupId) {
        let probe_self = self.clone();
        spawn_periodic_loop(
            Duration::from_millis(250),
            self.running.clone(),
            move || {
                let c = probe_self.clone();
                async move {
                    c.probe_chunk_nodes().await;
                }
            },
        );

        let repair_self = self.clone();
        spawn_periodic_loop(
            Duration::from_millis(400),
            self.running.clone(),
            move || {
                let c = repair_self.clone();
                async move {
                    if let Err(e) = c.repair_under_replicated_once(group_id).await {
                        debug!("re-replication cycle skipped: {e}");
                    }
                }
            },
        );

        let gc_self = self.clone();
        spawn_periodic_loop(
            Duration::from_millis(500),
            self.running.clone(),
            move || {
                let c = gc_self.clone();
                async move {
                    let now_ns = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(0);
                    if let Err(e) = c.run_gc_cycle_once(group_id, now_ns).await {
                        debug!("gc cycle skipped: {e}");
                    }
                }
            },
        );
    }

    /// Signals all coordinator background loops to stop.
    pub fn stop(&self) {
        self.running.store(false, Ordering::Relaxed);
    }
}
