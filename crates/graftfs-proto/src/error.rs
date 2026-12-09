//! Shared error taxonomy for GraftFS metadata, chunk, cluster, and client operations.

use graft_core::NodeId;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Convenient result alias for GraftFS operations.
pub type FsResult<T> = Result<T, FsError>;

/// Unified error type classifying retryable vs. fatal GraftFS failures.
#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum FsError {
    /// Target inode, path, or chunk was not found.
    #[error("not found: {0}")]
    NotFound(String),
    /// Entry already exists at the target path.
    #[error("already exists: {0}")]
    AlreadyExists(String),
    /// Operation required a directory but encountered another file kind.
    #[error("not a directory: {0}")]
    NotADirectory(String),
    /// Operation required a regular file or symlink but encountered a directory.
    #[error("is a directory: {0}")]
    IsADirectory(String),
    /// Directory cannot be removed while it still contains entries.
    #[error("directory not empty: {0}")]
    NotEmpty(String),
    /// Optimistic concurrency generation check failed.
    #[error("generation mismatch: expected {expected}, actual {actual}")]
    GenerationMismatch {
        /// Generation expected by caller.
        expected: u64,
        /// Current authoritative generation.
        actual: u64,
    },
    /// Contacted metadata server is not the current Raft leader.
    #[error("not leader (hint: {leader_hint:?})")]
    NotLeader {
        /// Known leader node identifier, if available.
        leader_hint: Option<NodeId>,
    },
    /// Requested metadata group is not hosted on the contacted server.
    #[error("group not found: {0}")]
    GroupNotFound(u64),
    /// Checksum, digest, or container integrity check failed.
    #[error("corrupt data: {0}")]
    CorruptData(String),
    /// Target storage server lacks capacity.
    #[error("no space left: {0}")]
    NoSpace(String),
    /// Fewer healthy chunk replicas than required for durability.
    #[error("insufficient replicas: {0}")]
    InsufficientReplicas(String),
    /// Caller supplied invalid arguments or unsupported parameters.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// Network or consensus operation timed out.
    #[error("operation timed out: {0}")]
    Timeout(String),
    /// Server backpressure queue is saturated; caller should back off and retry.
    #[error("overloaded: {0}")]
    Overloaded(String),
    /// Client or GC epoch is stale relative to cluster state.
    #[error("stale epoch: {0}")]
    EpochStale(String),
    /// Binary wire framing or serialization error.
    #[error("wire error: {0}")]
    Wire(String),
    /// Underlying filesystem or socket I/O error.
    #[error("I/O error: {0}")]
    Io(String),
    /// Unexpected internal error.
    #[error("internal error: {0}")]
    Internal(String),
}

impl FsError {
    /// Returns `true` if the operation is safe to retry (possibly against a different replica/leader).
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::NotLeader { .. }
                | Self::Timeout(_)
                | Self::Overloaded(_)
                | Self::EpochStale(_)
                | Self::Io(_)
                | Self::CorruptData(_)
        )
    }

    /// Returns the leader hint if this error is [`FsError::NotLeader`].
    pub fn leader_hint(&self) -> Option<NodeId> {
        match self {
            Self::NotLeader { leader_hint } => *leader_hint,
            _ => None,
        }
    }
}

impl From<std::io::Error> for FsError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err.to_string())
    }
}

