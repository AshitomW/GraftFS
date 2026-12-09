//! Failure-domain-aware and health-weighted chunk placement strategies (Strategy pattern).

use graftfs_proto::{ChunkNodeId, ChunkNodeInfo, FsError, FsResult};
use std::collections::HashSet;

/// Strategy trait selecting replica nodes for a chunk or repair target.
pub trait PlacementStrategy: Send + Sync {
    /// Selects `replication_factor` healthy chunk nodes from `candidates`, avoiding `exclude`.
    fn select(
        &self,
        candidates: &[ChunkNodeInfo],
        replication_factor: usize,
        exclude: &[ChunkNodeId],
        now_ms: u64,
    ) -> FsResult<Vec<ChunkNodeInfo>>;
}

/// Failure-domain-aware placement maximizing distinct zones/racks weighted by health and free capacity.
#[derive(Debug, Clone)]
pub struct HealthAwarePlacement {
    /// Minimum health score required to accept new chunk writes.
    pub min_health_score: f64,
    /// Maximum heartbeat age (ms) before considering a chunk node stale (`0` disables staleness check).
    pub max_stale_ms: u64,
}

impl Default for HealthAwarePlacement {
    fn default() -> Self {
        Self {
            min_health_score: 0.40,
            max_stale_ms: 0,
        }
    }
}

impl HealthAwarePlacement {
    fn score(node: &ChunkNodeInfo) -> f64 {
        let cap_factor = (node.free_bytes.max(1) as f64).log10().max(1.0);
        node.health_score * cap_factor
    }
}

impl PlacementStrategy for HealthAwarePlacement {
    fn select(
        &self,
        candidates: &[ChunkNodeInfo],
        replication_factor: usize,
        exclude: &[ChunkNodeId],
        now_ms: u64,
    ) -> FsResult<Vec<ChunkNodeInfo>> {
        if replication_factor == 0 {
            return Ok(Vec::new());
        }

        let excluded: HashSet<ChunkNodeId> = exclude.iter().copied().collect();
        let mut eligible: Vec<ChunkNodeInfo> = candidates
            .iter()
            .filter(|n| {
                !excluded.contains(&n.node_id)
                    && n.health_score >= self.min_health_score
                    && n.free_bytes > 0
                    && (self.max_stale_ms == 0
                        || now_ms.saturating_sub(n.last_seen_ms) <= self.max_stale_ms)
            })
            .cloned()
            .collect();

        eligible.sort_by(|a, b| {
            Self::score(b)
                .total_cmp(&Self::score(a))
                .then_with(|| a.node_id.cmp(&b.node_id))
        });

        if eligible.len() < replication_factor {
            return Err(FsError::InsufficientReplicas(format!(
                "need {replication_factor} healthy chunk nodes, found {}",
                eligible.len()
            )));
        }

        let mut selected = Vec::with_capacity(replication_factor);
        let mut used_ids = HashSet::new();
        let mut used_zones = HashSet::new();
        let mut used_racks = HashSet::new();

        // Pass 1: distinct zone AND distinct rack.
        for n in &eligible {
            if selected.len() == replication_factor {
                break;
            }
            if !used_zones.contains(&n.zone) && !used_racks.contains(&n.rack) {
                used_ids.insert(n.node_id);
                used_zones.insert(n.zone.clone());
                used_racks.insert(n.rack.clone());
                selected.push(n.clone());
            }
        }

        // Pass 2: distinct rack.
        for n in &eligible {
            if selected.len() == replication_factor {
                break;
            }
            if !used_ids.contains(&n.node_id) && !used_racks.contains(&n.rack) {
                used_ids.insert(n.node_id);
                used_racks.insert(n.rack.clone());
                selected.push(n.clone());
            }
        }

        // Pass 3: fill remaining slots by highest score.
        for n in &eligible {
            if selected.len() == replication_factor {
                break;
            }
            if !used_ids.contains(&n.node_id) {
                used_ids.insert(n.node_id);
                selected.push(n.clone());
            }
        }

        Ok(selected)
    }
}
