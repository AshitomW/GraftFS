//! Cluster placement, binary metadata RPC server, and self-healing coordinator for GraftFS.

pub mod coordinator;
pub mod meta_server;
pub mod placement;
pub mod worker;

pub use coordinator::ClusterCoordinator;
pub use meta_server::MetaRpcServer;
pub use placement::{HealthAwarePlacement, PlacementStrategy};
pub use worker::spawn_periodic_loop;
