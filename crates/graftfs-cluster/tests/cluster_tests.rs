#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graftfs_cluster::{HealthAwarePlacement, PlacementStrategy};
use graftfs_proto::{ChunkNodeInfo, FsError};

fn node(id: u64, rack: &str, zone: &str, health: f64, free_bytes: u64) -> ChunkNodeInfo {
    ChunkNodeInfo {
        node_id: id,
        addr: format!("127.0.0.1:{}", 9000 + id).parse().unwrap(),
        rack: rack.into(),
        zone: zone.into(),
        free_bytes,
        health_score: health,
        last_seen_ms: 1000,
    }
}

#[test]
fn test_failure_domain_aware_and_health_weighted_placement() {
    let placement = HealthAwarePlacement::default();
    let candidates = vec![
        node(1, "r1", "z1", 0.99, 100_000),
        node(2, "r1", "z1", 0.98, 100_000), // same rack & zone as 1
        node(3, "r2", "z2", 0.95, 100_000),
        node(4, "r3", "z3", 0.20, 100_000), // degraded health (<0.40) -> excluded
        node(5, "r4", "z3", 0.90, 100_000),
    ];

    let picked = placement.select(&candidates, 3, &[], 1000).unwrap();
    let ids: Vec<u64> = picked.iter().map(|n| n.node_id).collect();
    assert_eq!(
        ids,
        vec![1, 3, 5],
        "should span zones z1, z2, z3 and skip degraded node 4"
    );

    // Excluding node 1 & 3 leaves only 2 and 5 (2 healthy nodes) -> InsufficientReplicas for R=3.
    let err = placement.select(&candidates, 3, &[1, 3], 1000).unwrap_err();
    assert!(matches!(err, FsError::InsufficientReplicas(_)));
}
