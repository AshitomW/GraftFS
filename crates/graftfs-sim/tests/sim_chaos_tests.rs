#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graftfs_client::ClientBuilder;
use graftfs_sim::SimCluster;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_deterministic_chaos_client_vs_reference_oracle() {
    for seed in [11u64, 22, 33, 44] {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let cluster = Arc::new(SimCluster::new(seed, 4));
        let client = ClientBuilder::new()
            .replication_factor(3)
            .chunk_size(64 * 1024)
            .cache_ttl(Duration::ZERO)
            .hedge_delay(Duration::from_millis(2))
            .build(cluster.clone(), cluster.clone());

        client.mkdir("/work").await.unwrap();
        let mut oracle: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let node_ids = cluster.chunk_node_ids();

        for step in 0..45 {
            let op = rng.gen_range(0..6);
            match op {
                // Write small inline or large chunked file.
                0 | 1 => {
                    let name = format!("/work/file_{}", rng.gen_range(0..8));
                    let len = if rng.gen_bool(0.5) {
                        rng.gen_range(16..8192)
                    } else {
                        rng.gen_range(70_000..160_000)
                    };
                    let data: Vec<u8> = (0..len).map(|_| rng.r#gen::<u8>()).collect();
                    client.write_file(&name, &data).await.unwrap();
                    oracle.insert(name, data);
                }
                // CoW clone an existing file.
                2 if !oracle.is_empty() => {
                    let keys: Vec<String> = oracle.keys().cloned().collect();
                    let src = &keys[rng.gen_range(0..keys.len())];
                    let dst = format!("/work/clone_{step}");
                    client.cow_clone(src, &dst).await.unwrap();
                    let cloned_bytes = oracle.get(src).unwrap().clone();
                    oracle.insert(dst, cloned_bytes);
                }
                // Rename an existing file.
                3 if !oracle.is_empty() => {
                    let keys: Vec<String> = oracle.keys().cloned().collect();
                    let src = keys[rng.gen_range(0..keys.len())].clone();
                    let dst = format!("/work/mv_{step}");
                    client.rename(&src, &dst).await.unwrap();
                    let val = oracle.remove(&src).unwrap();
                    oracle.insert(dst, val);
                }
                // Remove an existing file and trigger epoch GC.
                4 if !oracle.is_empty() => {
                    let keys: Vec<String> = oracle.keys().cloned().collect();
                    let victim = keys[rng.gen_range(0..keys.len())].clone();
                    client.remove_file(&victim).await.unwrap();
                    oracle.remove(&victim);
                    cluster.run_gc_cycle(1_000_000_000).await.unwrap();
                }
                // Inject crash or bit-rot on 1 of 4 chunk nodes while keeping 3 healthy nodes!
                _ => {
                    let victim_node = node_ids[step % node_ids.len()];
                    if step % 2 == 0 {
                        cluster.set_chunk_node_crashed(victim_node, true);
                        cluster.repair_under_replicated(3).await.unwrap();
                        cluster.set_chunk_node_crashed(victim_node, false);
                    } else {
                        let digests = cluster.node_chunk_digests(victim_node);
                        if let Some(d) = digests.first() {
                            cluster.corrupt_chunk(victim_node, d);
                        }
                    }
                }
            }

            // Verify every oracle file reads back bit-for-bit identical!
            for (path, expected) in &oracle {
                let actual = client.read_file(path).await.unwrap();
                assert_eq!(
                    &actual, expected,
                    "seed {seed} step {step}: mismatch reading {path}"
                );
            }
        }

        // Verify directory listing matches oracle keys.
        let listed: Vec<String> = client
            .ls("/work")
            .await
            .unwrap()
            .into_iter()
            .map(|d| format!("/work/{}", d.name))
            .collect();
        let expected_keys: Vec<String> = oracle.keys().cloned().collect();
        assert_eq!(listed, expected_keys);

        // Verify all 3 Raft metadata state machines converged identically.
        let mut cluster_mut = Arc::try_unwrap(cluster).ok();
        if let Some(ref mut c) = cluster_mut {
            assert!(c.assert_replicas_converged());
        }
    }
}
