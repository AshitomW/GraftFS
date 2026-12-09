//! Deterministic simulation harness extending `graft-sim` to run `GraftFsClient`
//! against simulated Raft metadata clusters and fault-injectable chunk nodes.

use bytes::Bytes;
use graft_blob::compute_sha256;
use graft_core::{Index, Message, NodeId, QuorumModel, RaftConfig, RaftEngine, Role};
use graft_multigroup::{GroupId, MetadataRouter};
use graft_node::StateMachine;
use graft_sim::DeterministicRunner;
use graftfs_client::{ChunkTransport, MetadataTransport};
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{
    ChunkDigest, ChunkNodeId, ChunkNodeInfo, FsError, FsResult, MetaCommand, MetaReadRequest,
    MetaReadResponse, MetaResponse, ReadMode,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

/// Simulated in-memory chunk node supporting crash and bit-rot fault injection.
#[derive(Debug, Default)]
pub struct SimChunkNode {
    /// Whether this chunk node is currently crashed/unreachable.
    pub crashed: bool,
    /// Stored chunks keyed by SHA-256 digest.
    pub chunks: HashMap<ChunkDigest, Vec<u8>>,
    /// Epoch tracking for two-phase GC safety.
    pub touch_epochs: HashMap<ChunkDigest, u64>,
    /// Current observed GC epoch.
    pub current_epoch: u64,
}

impl SimChunkNode {
    /// Creates an empty healthy simulated chunk node.
    pub fn new() -> Self {
        Self {
            crashed: false,
            chunks: HashMap::new(),
            touch_epochs: HashMap::new(),
            current_epoch: 1,
        }
    }
}

struct SimClusterInner {
    runner: DeterministicRunner<Message>,
    raft_nodes: BTreeMap<NodeId, RaftEngine>,
    state_machines: BTreeMap<NodeId, FsMetadataStateMachine>,
    applied_responses: HashMap<(NodeId, Index), Vec<u8>>,
    metadata_router: MetadataRouter,
    chunk_nodes: BTreeMap<ChunkNodeId, (ChunkNodeInfo, SimChunkNode)>,
    rr_cursor: usize,
}

/// Deterministic cluster simulator implementing [`MetadataTransport`] and [`ChunkTransport`].
pub struct SimCluster {
    inner: Mutex<SimClusterInner>,
}

impl SimCluster {
    /// Creates a deterministic 3-node metadata Raft cluster and `chunk_count` simulated chunk nodes.
    pub fn new(seed: u64, chunk_count: usize) -> Self {
        let meta_ids = vec![1u64, 2, 3];
        let mut runner = DeterministicRunner::<Message>::new(seed, &meta_ids);
        runner
            .network
            .set_latency(Duration::from_millis(1), Duration::from_millis(5));

        let mut raft_nodes = BTreeMap::new();
        let mut state_machines = BTreeMap::new();

        for &id in &meta_ids {
            let cfg = RaftConfig {
                id,
                peers: meta_ids.clone(),
                learners: Vec::new(),
                witnesses: HashSet::new(),
                quorum_model: QuorumModel::Majority,
                election_tick: 8,
                heartbeat_tick: 2,
                pre_vote_enabled: true,
                check_quorum: true,
            };
            raft_nodes.insert(id, RaftEngine::with_seed(cfg, seed ^ id));
            state_machines.insert(id, FsMetadataStateMachine::new());
        }

        let mut chunk_nodes = BTreeMap::new();
        for i in 0..chunk_count {
            let nid = (i + 101) as ChunkNodeId;
            let addr: SocketAddr = SocketAddr::from(([127, 0, 0, 1], (10_000 + nid) as u16));
            let info = ChunkNodeInfo {
                node_id: nid,
                addr,
                rack: format!("rack-{}", i % 3),
                zone: format!("zone-{}", i % 3),
                free_bytes: 1024 * 1024 * 1024,
                health_score: 1.0,
                last_seen_ms: 0,
            };
            chunk_nodes.insert(nid, (info, SimChunkNode::new()));
        }

        let mut cluster = Self {
            inner: Mutex::new(SimClusterInner {
                runner,
                raft_nodes,
                state_machines,
                applied_responses: HashMap::new(),
                metadata_router: MetadataRouter::new_with_root(1, meta_ids),
                chunk_nodes,
                rr_cursor: 0,
            }),
        };
        cluster.step_until_leader();
        cluster
    }

    fn step_round(inner: &mut SimClusterInner) {
        let ids: Vec<NodeId> = inner.raft_nodes.keys().copied().collect();
        for id in ids {
            let ready = {
                let engine = inner.raft_nodes.get_mut(&id);
                let Some(e) = engine else { continue };
                e.tick();
                e.take_ready()
            };
            if let Some(sm) = inner.state_machines.get_mut(&id) {
                for entry in ready.committed_entries {
                    if entry.entry_type == graft_core::EntryType::Normal {
                        let resp_bytes = sm.apply(&entry.data);
                        inner
                            .applied_responses
                            .insert((id, entry.index), resp_bytes);
                    }
                }
            }
            let now = inner.runner.clock.now();
            for msg in ready.messages {
                inner.runner.network.send(msg.from, msg.to, msg, now);
            }
        }
        let delivered = inner.runner.step(Duration::from_millis(3));
        for sim_msg in delivered {
            if let Some(target) = inner.raft_nodes.get_mut(&sim_msg.destination) {
                target.step(sim_msg.payload);
            }
        }
    }

    fn current_leader_id(inner: &SimClusterInner) -> Option<NodeId> {
        inner
            .raft_nodes
            .iter()
            .find(|(_, e)| e.role == Role::Leader)
            .map(|(&id, _)| id)
    }

    /// Advances simulation ticks until a Raft metadata leader is elected.
    pub fn step_until_leader(&mut self) -> NodeId {
        let mut guard = self.inner.lock();
        for _ in 0..200 {
            if let Some(lid) = Self::current_leader_id(&guard) {
                return lid;
            }
            Self::step_round(&mut guard);
        }
        0
    }

    /// Marks a simulated chunk node crashed or healthy.
    pub fn set_chunk_node_crashed(&self, node_id: ChunkNodeId, crashed: bool) {
        let mut guard = self.inner.lock();
        if let Some((info, node)) = guard.chunk_nodes.get_mut(&node_id) {
            node.crashed = crashed;
            info.health_score = if crashed { 0.0 } else { 1.0 };
        }
    }

    /// Injects silent bit-rot into a stored chunk on `node_id`.
    pub fn corrupt_chunk(&self, node_id: ChunkNodeId, digest: &ChunkDigest) {
        let mut guard = self.inner.lock();
        if let Some((_, node)) = guard.chunk_nodes.get_mut(&node_id)
            && let Some(bytes) = node.chunks.get_mut(digest)
            && let Some(first) = bytes.first_mut()
        {
            *first ^= 0xFF;
        }
    }

    /// Returns the list of simulated chunk node identifiers.
    pub fn chunk_node_ids(&self) -> Vec<ChunkNodeId> {
        self.inner.lock().chunk_nodes.keys().copied().collect()
    }

    /// Returns all chunk digests currently stored on simulated node `node_id`.
    pub fn node_chunk_digests(&self, node_id: ChunkNodeId) -> Vec<ChunkDigest> {
        self.inner
            .lock()
            .chunk_nodes
            .get(&node_id)
            .map(|(_, n)| n.chunks.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Verifies that all 3 Raft metadata state machines have converged to identical state.
    pub fn assert_replicas_converged(&mut self) -> bool {
        let mut guard = self.inner.lock();
        for _ in 0..30 {
            Self::step_round(&mut guard);
        }
        let snaps: Vec<Vec<u8>> = guard
            .state_machines
            .values()
            .map(StateMachine::snapshot)
            .collect();
        snaps.windows(2).all(|w| w[0] == w[1])
    }

    /// Executes a deterministic re-replication pass across live simulated chunk nodes.
    pub async fn repair_under_replicated(&self, rf: usize) -> FsResult<usize> {
        let healthy_nodes: Vec<ChunkNodeId> = {
            let guard = self.inner.lock();
            guard
                .chunk_nodes
                .iter()
                .filter(|(_, (info, node))| !node.crashed && info.health_score > 0.4)
                .map(|(&nid, _)| nid)
                .collect()
        };
        let resp = self
            .send_read(
                1,
                ReadMode::Linearizable,
                MetaReadRequest::ListUnderReplicated {
                    replication_factor: rf,
                    healthy_nodes: Some(healthy_nodes),
                },
            )
            .await?;
        let under = match resp {
            MetaReadResponse::UnderReplicated(l) => l,
            _ => return Ok(0),
        };

        let mut repaired = 0usize;
        for (digest, meta) in under {
            let mut healthy_reps = Vec::new();
            let mut payload_opt = None;
            {
                let guard = self.inner.lock();
                for &nid in &meta.replicas {
                    if let Some((info, node)) = guard.chunk_nodes.get(&nid)
                        && !node.crashed
                        && info.health_score > 0.4
                    {
                        healthy_reps.push(nid);
                        if payload_opt.is_none()
                            && let Some(bytes) = node.chunks.get(&digest)
                            && compute_sha256(bytes) == digest
                        {
                            payload_opt = Some(bytes.clone());
                        }
                    }
                }
            }
            let Some(bytes) = payload_opt else {
                continue;
            };
            if healthy_reps.len() >= rf {
                continue;
            }
            let new_reps = {
                let mut guard = self.inner.lock();
                let mut reps = healthy_reps.clone();
                for (&nid, (info, node)) in &mut guard.chunk_nodes {
                    if reps.len() >= rf {
                        break;
                    }
                    if !node.crashed && info.health_score > 0.4 && !reps.contains(&nid) {
                        node.chunks.insert(digest, bytes.clone());
                        let ep = node.current_epoch;
                        node.touch_epochs.insert(digest, ep);
                        reps.push(nid);
                    }
                }
                reps
            };
            if new_reps != meta.replicas {
                let _ = self
                    .send_write(
                        1,
                        MetaCommand::UpdateChunkReplicas {
                            digest,
                            replicas: new_reps,
                        },
                    )
                    .await?;
                repaired += 1;
            }
        }
        Ok(repaired)
    }

    /// Executes a deterministic two-phase epoch GC cycle against simulated chunk nodes.
    pub async fn run_gc_cycle(&self, now_ns: u64) -> FsResult<usize> {
        let epoch = match self.send_write(1, MetaCommand::AdvanceGcEpoch).await? {
            MetaResponse::GcEpoch(e) => e,
            _ => return Ok(0),
        };
        let tombs = match self
            .send_read(
                1,
                ReadMode::Linearizable,
                MetaReadRequest::ListReapableTombstones {
                    current_epoch: epoch,
                    min_age_ns: 0,
                    now_ns,
                },
            )
            .await?
        {
            MetaReadResponse::ReapableTombstones(t) => t,
            _ => return Ok(0),
        };
        if tombs.is_empty() {
            return Ok(0);
        }

        let mut digests = Vec::new();
        {
            let mut guard = self.inner.lock();
            for tomb in tombs {
                for rid in tomb.replicas {
                    if let Some((_, node)) = guard.chunk_nodes.get_mut(&rid)
                        && !node.crashed
                    {
                        let touched = node.touch_epochs.get(&tomb.digest).copied().unwrap_or(0);
                        if touched < tomb.epoch + 1 {
                            node.chunks.remove(&tomb.digest);
                            node.touch_epochs.remove(&tomb.digest);
                        }
                    }
                }
                digests.push(tomb.digest);
            }
        }

        match self
            .send_write(1, MetaCommand::ReapGcTombstones { digests })
            .await?
        {
            MetaResponse::Reaped(n) => Ok(n),
            _ => Ok(0),
        }
    }
}

impl MetadataTransport for SimCluster {
    async fn send_write(&self, _group_id: GroupId, cmd: MetaCommand) -> FsResult<MetaResponse> {
        let payload = serde_json::to_vec(&cmd).map_err(|e| FsError::Wire(e.to_string()))?;
        let mut guard = self.inner.lock();

        let mut leader_id = None;
        for _ in 0..100 {
            if let Some(lid) = Self::current_leader_id(&guard) {
                leader_id = Some(lid);
                break;
            }
            Self::step_round(&mut guard);
        }
        let lid = leader_id.ok_or(FsError::NotLeader { leader_hint: None })?;
        let target_idx = guard
            .raft_nodes
            .get_mut(&lid)
            .ok_or(FsError::NotLeader { leader_hint: None })?
            .propose(payload)
            .map_err(|_| FsError::NotLeader { leader_hint: None })?;

        for _ in 0..150 {
            Self::step_round(&mut guard);
            if let Some(resp_bytes) = guard.applied_responses.remove(&(lid, target_idx)) {
                return serde_json::from_slice(&resp_bytes)
                    .map_err(|e| FsError::Wire(e.to_string()));
            }
        }

        Err(FsError::Timeout("simulation commit timeout".into()))
    }

    async fn send_read(
        &self,
        _group_id: GroupId,
        _mode: ReadMode,
        req: MetaReadRequest,
    ) -> FsResult<MetaReadResponse> {
        let guard = self.inner.lock();
        let lid =
            Self::current_leader_id(&guard).ok_or(FsError::NotLeader { leader_hint: None })?;
        let sm = guard
            .state_machines
            .get(&lid)
            .ok_or_else(|| FsError::Internal("missing leader sm".into()))?;
        Ok(sm.query(&req))
    }

    async fn allocate_placement(
        &self,
        chunk_count: usize,
        replication_factor: usize,
    ) -> FsResult<Vec<Vec<ChunkNodeInfo>>> {
        let mut guard = self.inner.lock();
        let healthy: Vec<ChunkNodeInfo> = guard
            .chunk_nodes
            .values()
            .filter(|(info, node)| !node.crashed && info.health_score > 0.4)
            .map(|(info, _)| info.clone())
            .collect();
        if healthy.len() < replication_factor {
            return Err(FsError::InsufficientReplicas(format!(
                "only {} healthy simulated chunk nodes",
                healthy.len()
            )));
        }
        let mut out = Vec::with_capacity(chunk_count);
        for _ in 0..chunk_count {
            let mut rotated = healthy.clone();
            let off = guard.rr_cursor % rotated.len();
            guard.rr_cursor += 1;
            rotated.rotate_left(off);
            rotated.truncate(replication_factor);
            out.push(rotated);
        }
        Ok(out)
    }

    async fn resolve_group(&self, key: &[u8]) -> FsResult<GroupId> {
        Ok(self
            .inner
            .lock()
            .metadata_router
            .find_group(key)
            .unwrap_or(1))
    }

    async fn resolve_chunk_node(&self, node_id: ChunkNodeId) -> FsResult<Option<SocketAddr>> {
        Ok(self
            .inner
            .lock()
            .chunk_nodes
            .get(&node_id)
            .map(|(info, _)| info.addr))
    }
}

impl ChunkTransport for SimCluster {
    async fn put_chunk(
        &self,
        node_id: ChunkNodeId,
        _addr: SocketAddr,
        expected_digest: Option<ChunkDigest>,
        data: Bytes,
    ) -> FsResult<(ChunkDigest, u64)> {
        let digest = compute_sha256(&data);
        if let Some(exp) = expected_digest
            && exp != digest
        {
            return Err(FsError::CorruptData("digest mismatch".into()));
        }
        let mut guard = self.inner.lock();
        let (_, node) = guard
            .chunk_nodes
            .get_mut(&node_id)
            .ok_or_else(|| FsError::NotFound(format!("sim chunk node {node_id}")))?;
        if node.crashed {
            return Err(FsError::Io(format!("sim chunk node {node_id} crashed")));
        }
        let ep = node.current_epoch;
        node.chunks.insert(digest, data.to_vec());
        node.touch_epochs.insert(digest, ep);
        Ok((digest, data.len() as u64))
    }

    async fn get_chunk(
        &self,
        node_id: ChunkNodeId,
        _addr: SocketAddr,
        digest: ChunkDigest,
        offset: u64,
        len: Option<u64>,
    ) -> FsResult<Bytes> {
        let guard = self.inner.lock();
        let (_, node) = guard
            .chunk_nodes
            .get(&node_id)
            .ok_or_else(|| FsError::NotFound(format!("sim chunk node {node_id}")))?;
        if node.crashed {
            return Err(FsError::Io(format!("sim chunk node {node_id} crashed")));
        }
        let bytes = node
            .chunks
            .get(&digest)
            .ok_or_else(|| FsError::NotFound(format!("chunk {digest:?}")))?;
        if compute_sha256(bytes) != digest {
            return Err(FsError::CorruptData("simulated bit-rot detected".into()));
        }
        let start = (offset as usize).min(bytes.len());
        let end = match len {
            Some(l) => start.saturating_add(l as usize).min(bytes.len()),
            None => bytes.len(),
        };
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn delete_chunk(
        &self,
        node_id: ChunkNodeId,
        _addr: SocketAddr,
        digest: ChunkDigest,
        delete_epoch: u64,
        min_live_epoch: u64,
    ) -> FsResult<bool> {
        let mut guard = self.inner.lock();
        let (_, node) = guard
            .chunk_nodes
            .get_mut(&node_id)
            .ok_or_else(|| FsError::NotFound(format!("sim chunk node {node_id}")))?;
        if node.crashed {
            return Err(FsError::Io(format!("sim chunk node {node_id} crashed")));
        }
        node.current_epoch = node.current_epoch.max(delete_epoch + 1);
        let touched = node.touch_epochs.get(&digest).copied().unwrap_or(0);
        if touched >= min_live_epoch {
            return Ok(false);
        }
        node.touch_epochs.remove(&digest);
        Ok(node.chunks.remove(&digest).is_some())
    }
}
