//! Core GraftFS types, metadata commands, chunk descriptors, and RPC payloads.

use crate::codec::StorageCodec;
use crate::error::{FsError, FsResult};
use graft_core::NodeId;
use graft_multigroup::{GroupId, RangeDescriptor};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

/// Unique inode identifier within a metadata namespace.
pub type InodeId = u64;

/// 256-bit content-addressed chunk digest.
pub type ChunkDigest = [u8; 32];

/// Unique chunk storage server identifier.
pub type ChunkNodeId = u64;

/// Root directory inode number.
pub const ROOT_INODE: InodeId = 1;

/// Default fixed chunk size for striped large files (4 MiB).
pub const DEFAULT_CHUNK_SIZE: usize = 4 * 1024 * 1024;

/// Default sub-block size inside each chunk container (64 KiB).
pub const DEFAULT_SUBBLOCK_SIZE: usize = 64 * 1024;

/// Maximum regular file size stored inline inside metadata (64 KiB).
pub const INLINE_THRESHOLD: usize = 64 * 1024;

/// File kind stored in an [`Inode`] and [`Dentry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileKind {
    /// Regular byte file.
    Regular,
    /// Directory containing child dentries.
    Directory,
    /// Symbolic link storing target path bytes.
    Symlink,
}

/// Authoritative file or directory metadata record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inode {
    /// Unique inode ID.
    pub ino: InodeId,
    /// File kind.
    pub kind: FileKind,
    /// POSIX permission mode bits.
    pub mode: u32,
    /// Logical byte size.
    pub size: u64,
    /// Monotonic generation bumped on every content/size mutation.
    pub generation: u64,
    /// Link count.
    pub nlink: u32,
    /// Creation time in nanoseconds since UNIX epoch.
    pub ctime_ns: u64,
    /// Modification time in nanoseconds since UNIX epoch.
    pub mtime_ns: u64,
    /// Inline payload present for regular files / symlinks up to [`INLINE_THRESHOLD`].
    #[serde(with = "crate::b64::opt_vec")]
    pub inline_data: Option<Vec<u8>>,
    /// When `true`, file is frozen as an immutable CoW snapshot.
    pub immutable_snap: bool,
}

/// Directory entry mapping `(parent_ino, name)` to a child inode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dentry {
    /// Parent directory inode.
    pub parent_ino: InodeId,
    /// Entry name (single path component, no `/`).
    pub name: String,
    /// Target child inode.
    pub child_ino: InodeId,
    /// Target child file kind.
    pub kind: FileKind,
}

/// Byte-range extent mapping `[file_offset, file_offset + len)` to an immutable CAS chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Extent {
    /// Starting byte offset within the file.
    pub file_offset: u64,
    /// Byte length covered by this extent.
    pub len: u64,
    /// Content digest of the backing chunk.
    pub chunk_digest: ChunkDigest,
    /// Starting byte offset within the backing chunk (always 0 for full chunks, >0 on partial CoW).
    pub chunk_offset: u64,
    /// Storage compression codec used by the chunk.
    pub codec: StorageCodec,
}

/// Lifecycle state of a CAS chunk tracked in metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChunkState {
    /// Replicated and healthy.
    Live,
    /// Quarantined with refcount 0 awaiting grace-period expiry and deletion.
    Quarantined,
}

/// Authoritative metadata tracking a chunk's refcount, placement, and GC status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkMeta {
    /// Raw uncompressed byte length of the chunk.
    pub raw_size: u32,
    /// Number of live file extents referencing this chunk.
    pub refcount: u64,
    /// Current chunk-server node IDs holding verified replicas.
    pub replicas: Vec<ChunkNodeId>,
    /// Current chunk lifecycle state.
    pub state: ChunkState,
    /// Quarantine epoch recorded when `refcount` reached 0 (if quarantined).
    pub quarantined_epoch: Option<u64>,
    /// Quarantine timestamp (ns) recorded when `refcount` reached 0.
    pub quarantined_at_ns: Option<u64>,
}

/// Descriptor for a chunk storage node registered in the cluster.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChunkNodeInfo {
    /// Unique chunk node identifier.
    pub node_id: ChunkNodeId,
    /// TCP endpoint of the chunk server.
    pub addr: SocketAddr,
    /// Failure-domain rack identifier.
    pub rack: String,
    /// Failure-domain availability zone identifier.
    pub zone: String,
    /// Advertised free storage capacity in bytes.
    pub free_bytes: u64,
    /// Health score in `[0.0, 1.0]` (`1.0` = fully healthy).
    pub health_score: f64,
    /// Last heartbeat timestamp in milliseconds.
    pub last_seen_ms: u64,
}

/// Tombstone emitted when a chunk's refcount drops to 0.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcTombstone {
    /// Content digest eligible for physical deletion after grace period.
    pub digest: ChunkDigest,
    /// Cluster GC epoch when the tombstone was created.
    pub epoch: u64,
    /// Timestamp (ns) when the tombstone was created.
    pub quarantined_at_ns: u64,
    /// Replica node IDs currently storing this chunk.
    pub replicas: Vec<ChunkNodeId>,
}

/// Two-phase commit transaction state for crash-safe cross-shard `rename`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrossShardTxnPhase {
    /// Source entry is locked in `Prepared` state awaiting target commit.
    Prepared,
    /// Target dentry has been committed on destination shard.
    TargetCommitted,
    /// Source entry was removed; transaction completed.
    Finalized,
    /// Transaction aborted and source lock released.
    Aborted,
}

/// Persistent cross-shard rename transaction record stored in Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrossShardTxnState {
    /// Globally unique transaction identifier.
    pub txn_id: u64,
    /// Source parent directory inode.
    pub src_parent: InodeId,
    /// Source entry name.
    pub src_name: String,
    /// Child inode being moved.
    pub child_ino: InodeId,
    /// Child file kind.
    pub kind: FileKind,
    /// Destination metadata shard group ID.
    pub dst_group: GroupId,
    /// Destination parent directory inode.
    pub dst_parent: InodeId,
    /// Destination entry name.
    pub dst_name: String,
    /// Current 2PC phase.
    pub phase: CrossShardTxnPhase,
}

/// Extent descriptor paired with its uploaded replica nodes for [`MetaCommand::CommitExtents`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtentWrite {
    /// File byte extent.
    pub extent: Extent,
    /// Raw uncompressed byte size of the backing chunk.
    pub chunk_raw_size: u32,
    /// Chunk node IDs holding verified replicas.
    pub replicas: Vec<ChunkNodeId>,
}

/// Replicated metadata state-machine commands committed through Graft Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaCommand {
    /// Create a directory under `parent`.
    Mkdir {
        /// Parent directory inode.
        parent: InodeId,
        /// New directory name.
        name: String,
        /// POSIX mode bits.
        mode: u32,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Create an empty regular file under `parent`.
    CreateFile {
        /// Parent directory inode.
        parent: InodeId,
        /// File name.
        name: String,
        /// POSIX mode bits.
        mode: u32,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Create or atomically overwrite a small inline file (`<= INLINE_THRESHOLD`).
    PutInline {
        /// Parent directory inode.
        parent: InodeId,
        /// File name.
        name: String,
        /// Raw inline file bytes.
        #[serde(with = "crate::b64::vec")]
        data: Vec<u8>,
        /// POSIX mode bits (used when creating a new inode).
        mode: u32,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Atomically commit extent pointers for `ino`, verifying `expected_gen`.
    CommitExtents {
        /// Target file inode.
        ino: InodeId,
        /// Expected current generation (or `None` to skip fencing).
        expected_gen: Option<u64>,
        /// New logical file size in bytes.
        new_size: u64,
        /// Complete replacement extent list (or patched range when `replace_all` is `false`).
        extents: Vec<ExtentWrite>,
        /// When `true`, replaces all existing extents on `ino` with `extents`.
        replace_all: bool,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Truncate or extend a regular file to `new_size`.
    Truncate {
        /// Target file inode.
        ino: InodeId,
        /// Expected generation, if fenced.
        expected_gen: Option<u64>,
        /// New logical size in bytes.
        new_size: u64,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Remove a file or symlink from `parent`.
    Unlink {
        /// Parent directory inode.
        parent: InodeId,
        /// Entry name.
        name: String,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Remove an empty directory from `parent`.
    Rmdir {
        /// Parent directory inode.
        parent: InodeId,
        /// Directory name.
        name: String,
    },
    /// Atomically rename an entry within the same metadata shard.
    Rename {
        /// Source parent directory inode.
        src_parent: InodeId,
        /// Source entry name.
        src_name: String,
        /// Destination parent directory inode.
        dst_parent: InodeId,
        /// Destination entry name.
        dst_name: String,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Perform an $O(1)$ copy-on-write clone of `src_ino` to `(dst_parent, dst_name)`.
    CowClone {
        /// Source regular file inode.
        src_ino: InodeId,
        /// Destination parent directory inode.
        dst_parent: InodeId,
        /// Destination entry name.
        dst_name: String,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Perform an $O(1)$ metadata-only recursive CoW snapshot of `src_dir_ino`.
    SnapshotDir {
        /// Source directory inode.
        src_dir_ino: InodeId,
        /// Destination parent directory inode.
        dst_parent: InodeId,
        /// Snapshot directory name.
        dst_name: String,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Phase 1 of cross-shard rename on source shard: lock source dentry.
    PrepareCrossShardRename {
        /// Transaction identifier.
        txn_id: u64,
        /// Source parent inode.
        src_parent: InodeId,
        /// Source entry name.
        src_name: String,
        /// Destination shard group ID.
        dst_group: GroupId,
        /// Destination parent inode.
        dst_parent: InodeId,
        /// Destination entry name.
        dst_name: String,
    },
    /// Phase 2 of cross-shard rename on destination shard: link moved inode.
    CommitCrossShardRenameTarget {
        /// Transaction identifier.
        txn_id: u64,
        /// Destination parent inode.
        dst_parent: InodeId,
        /// Destination entry name.
        dst_name: String,
        /// Moved inode descriptor (inserted if absent on dst shard).
        inode: Inode,
        /// Moved file extents (if regular file).
        extents: Vec<ExtentWrite>,
    },
    /// Phase 3 of cross-shard rename on source shard: drop source dentry.
    FinalizeCrossShardRename {
        /// Transaction identifier.
        txn_id: u64,
        /// Timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Abort a prepared cross-shard rename and release the source lock.
    AbortCrossShardRename {
        /// Transaction identifier.
        txn_id: u64,
    },
    /// Update the healthy replica list for a chunk (after auto re-replication).
    UpdateChunkReplicas {
        /// Target chunk digest.
        digest: ChunkDigest,
        /// Updated replica node IDs.
        replicas: Vec<ChunkNodeId>,
    },
    /// Remove a corrupt replica node from a chunk's replica list.
    MarkChunkCorrupt {
        /// Target chunk digest.
        digest: ChunkDigest,
        /// Chunk node ID where corruption was observed.
        bad_node: ChunkNodeId,
    },
    /// Advance the monotonic cluster GC epoch.
    AdvanceGcEpoch,
    /// Remove reaped GC tombstones from metadata once physical chunk deletes finish.
    ReapGcTombstones {
        /// Digests successfully deleted from chunk servers.
        digests: Vec<ChunkDigest>,
    },
}

const RAFT_CMD_JSON: u8 = 0x00;
const RAFT_CMD_PUT_INLINE_BIN: u8 = 0x01;

impl MetaCommand {
    /// Encodes a metadata command for Raft log replication, using a compact 1.0x binary
    /// encoding for `PutInline` payloads and falling back to tagged JSON otherwise.
    pub fn encode_raft_bytes(&self) -> FsResult<Vec<u8>> {
        match self {
            Self::PutInline {
                parent,
                name,
                data,
                mode,
                now_ns,
            } => {
                let name_len = u32::try_from(name.len())
                    .map_err(|_| FsError::InvalidArgument("name exceeds u32".into()))?;
                let data_len = u32::try_from(data.len())
                    .map_err(|_| FsError::InvalidArgument("inline payload exceeds u32".into()))?;
                let mut out = Vec::with_capacity(29 + name.len() + data.len());
                out.push(RAFT_CMD_PUT_INLINE_BIN);
                out.extend_from_slice(&parent.to_le_bytes());
                out.extend_from_slice(&mode.to_le_bytes());
                out.extend_from_slice(&now_ns.to_le_bytes());
                out.extend_from_slice(&name_len.to_le_bytes());
                out.extend_from_slice(&data_len.to_le_bytes());
                out.extend_from_slice(name.as_bytes());
                out.extend_from_slice(data);
                Ok(out)
            }
            other => {
                let mut out = Vec::with_capacity(128);
                out.push(RAFT_CMD_JSON);
                serde_json::to_writer(&mut out, other).map_err(|e| FsError::Wire(e.to_string()))?;
                Ok(out)
            }
        }
    }

    /// Decodes a Raft log entry produced by [`Self::encode_raft_bytes`] or legacy raw JSON.
    pub fn decode_raft_bytes(bytes: &[u8]) -> FsResult<Self> {
        let Some(&tag) = bytes.first() else {
            return Err(FsError::Wire("empty MetaCommand payload".into()));
        };
        if tag == b'{' {
            return serde_json::from_slice(bytes).map_err(|e| FsError::Wire(e.to_string()));
        }
        match tag {
            RAFT_CMD_JSON => {
                serde_json::from_slice(&bytes[1..]).map_err(|e| FsError::Wire(e.to_string()))
            }
            RAFT_CMD_PUT_INLINE_BIN => {
                if bytes.len() < 29 {
                    return Err(FsError::Wire("truncated binary PutInline command".into()));
                }
                let parent = u64::from_le_bytes(
                    bytes[1..9]
                        .try_into()
                        .map_err(|_| FsError::Wire("bad parent".into()))?,
                );
                let mode = u32::from_le_bytes(
                    bytes[9..13]
                        .try_into()
                        .map_err(|_| FsError::Wire("bad mode".into()))?,
                );
                let now_ns = u64::from_le_bytes(
                    bytes[13..21]
                        .try_into()
                        .map_err(|_| FsError::Wire("bad now_ns".into()))?,
                );
                let name_len = u32::from_le_bytes(
                    bytes[21..25]
                        .try_into()
                        .map_err(|_| FsError::Wire("bad name_len".into()))?,
                ) as usize;
                let data_len = u32::from_le_bytes(
                    bytes[25..29]
                        .try_into()
                        .map_err(|_| FsError::Wire("bad data_len".into()))?,
                ) as usize;

                let name_end = 29usize
                    .checked_add(name_len)
                    .ok_or_else(|| FsError::Wire("name_len overflow".into()))?;
                let data_end = name_end
                    .checked_add(data_len)
                    .ok_or_else(|| FsError::Wire("data_len overflow".into()))?;
                if data_end != bytes.len() {
                    return Err(FsError::Wire(
                        "binary PutInline command length mismatch".into(),
                    ));
                }
                let name = std::str::from_utf8(&bytes[29..name_end])
                    .map_err(|e| FsError::Wire(e.to_string()))?
                    .to_string();
                let data = bytes[name_end..data_end].to_vec();
                Ok(Self::PutInline {
                    parent,
                    name,
                    data,
                    mode,
                    now_ns,
                })
            }
            other => Err(FsError::Wire(format!(
                "unknown MetaCommand encoding tag: {other}"
            ))),
        }
    }
}

/// Result returned from applying a [`MetaCommand`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaResponse {
    /// Operation succeeded returning the resulting [`Inode`].
    Inode(Inode),
    /// Operation succeeded with no payload.
    Ok,
    /// Cross-shard prepare succeeded with the source inode and extents to replicate.
    PreparedRename {
        /// Source inode metadata.
        inode: Inode,
        /// Extents associated with the source inode.
        extents: Vec<ExtentWrite>,
    },
    /// Operation returned the new GC epoch.
    GcEpoch(u64),
    /// Number of tombstones reaped.
    Reaped(usize),
    /// Operation rejected cleanly by deterministic state-machine rules.
    Err(FsError),
}

/// Consistency level requested for metadata read operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadMode {
    /// Strong linearizable read via Graft `LeaseManager` or `ReadIndex`.
    Linearizable,
    /// Consistent prefix/snapshot read served locally up to `read_ts`.
    FollowerSnapshot(u64),
}

/// Read-only query executed against `FsMetadataStateMachine`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaReadRequest {
    /// Fetch inode attributes by ID.
    Stat(InodeId),
    /// Lookup a single child entry under `parent`.
    Lookup {
        /// Parent directory inode.
        parent: InodeId,
        /// Child entry name.
        name: String,
    },
    /// Resolve an absolute path (e.g., `/a/b/c`) starting from `ROOT_INODE`.
    ResolvePath(String),
    /// List directory entries under `dir_ino`.
    ReadDir {
        /// Directory inode.
        dir_ino: InodeId,
        /// Optional exclusive cursor (last seen entry name).
        cursor: Option<String>,
        /// Maximum entries to return.
        limit: usize,
    },
    /// Fetch file attributes and extents overlapping `[offset, offset + len)`.
    GetExtents {
        /// Target file inode.
        ino: InodeId,
        /// Range start offset.
        offset: u64,
        /// Range byte length (`u64::MAX` for full file).
        len: u64,
    },
    /// Resolve `path` and fetch file attributes, overlapping extents, and chunk replicas in 1 RTT.
    ResolveAndGetExtents {
        /// Normalized absolute path (e.g. `"/dir/file"`).
        path: String,
        /// Range start offset.
        offset: u64,
        /// Range byte length (`u64::MAX` for full file).
        len: u64,
    },
    /// Fetch chunk metadata by digest.
    GetChunkMeta(ChunkDigest),
    /// List chunks with fewer healthy replicas than `replication_factor`.
    ListUnderReplicated {
        /// Desired replication factor.
        replication_factor: usize,
        /// Optional live healthy chunk node IDs used to exclude dead/degraded replicas.
        healthy_nodes: Option<Vec<ChunkNodeId>>,
    },
    /// List quarantined tombstones older than `min_age_ns` and strictly below `current_epoch`.
    ListReapableTombstones {
        /// Current cluster GC epoch.
        current_epoch: u64,
        /// Minimum quarantine age in nanoseconds.
        min_age_ns: u64,
        /// Current timestamp in nanoseconds.
        now_ns: u64,
    },
    /// Return summary statistics for the shard.
    Stats,
}

/// Summary statistics for a metadata shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaShardStats {
    /// Total inode count.
    pub inode_count: usize,
    /// Total live chunk count.
    pub live_chunk_count: usize,
    /// Total quarantined tombstone count.
    pub quarantined_count: usize,
    /// Current GC epoch.
    pub gc_epoch: u64,
}

/// Response to a [`MetaReadRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetaReadResponse {
    /// Single inode result.
    Inode(Inode),
    /// Directory listing slice plus `has_more` flag.
    Entries {
        /// Directory entries in lexicographical order.
        entries: Vec<Dentry>,
        /// True if additional entries exist after this page.
        has_more: bool,
    },
    /// File inode and matching extents.
    FileExtents {
        /// Inode metadata.
        inode: Inode,
        /// Overlapping extents ordered by `file_offset`.
        extents: Vec<Extent>,
        /// Replica placements for each chunk referenced by `extents`.
        chunk_replicas: Vec<(ChunkDigest, Vec<ChunkNodeId>)>,
    },
    /// Single chunk metadata record.
    ChunkMeta(ChunkMeta),
    /// Under-replicated chunks `(digest, ChunkMeta)`.
    UnderReplicated(Vec<(ChunkDigest, ChunkMeta)>),
    /// Tombstones eligible for physical deletion.
    ReapableTombstones(Vec<GcTombstone>),
    /// Shard statistics.
    Stats(MetaShardStats),
    /// Read error (e.g., `NotFound`).
    Err(FsError),
}

/// Binary wire metadata header for metadata RPC requests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetaWireRequest {
    /// Mutating command routed to `group_id`.
    Write {
        /// Target consensus group ID.
        group_id: GroupId,
        /// Command payload.
        cmd: MetaCommand,
    },
    /// Read query routed to `group_id` with requested consistency.
    Read {
        /// Target consensus group ID.
        group_id: GroupId,
        /// Requested consistency mode.
        mode: ReadMode,
        /// Read query.
        req: MetaReadRequest,
    },
    /// Allocate chunk placement sets for `chunk_count` chunks with `replication_factor`.
    AllocatePlacement {
        /// Number of chunks to place.
        chunk_count: usize,
        /// Desired replica count per chunk.
        replication_factor: usize,
    },
    /// Query which metadata group owns `key`.
    ResolveGroup {
        /// Routing key bytes.
        #[serde(with = "crate::b64::vec")]
        key: Vec<u8>,
    },
    /// Query current cluster leader info for `group_id`.
    LeaderInfo {
        /// Consensus group ID.
        group_id: GroupId,
    },
    /// Query registered chunk nodes and their addresses.
    GetChunkNodes,
    /// Query current metadata shard map for client-side caching.
    GetShardMap,
}

/// Binary wire metadata header for metadata RPC responses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetaWireResponse {
    /// Response to [`MetaWireRequest::Write`].
    Write(MetaResponse),
    /// Response to [`MetaWireRequest::Read`].
    Read(MetaReadResponse),
    /// Placement replica sets returned from coordinator/server.
    Placement(Vec<Vec<ChunkNodeInfo>>),
    /// Registered chunk nodes directory.
    ChunkNodes(Vec<ChunkNodeInfo>),
    /// Metadata shard range descriptors.
    ShardMap(Vec<RangeDescriptor>),
    /// Resolved group ID.
    Group(GroupId),
    /// Current leader hint.
    Leader(Option<NodeId>),
    /// RPC error (e.g. `NotLeader`, `Timeout`).
    Err(FsError),
}

/// Binary wire metadata header for chunk server requests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ChunkWireRequest {
    /// Store raw chunk payload (`payload` bytes carried in binary frame body).
    Put {
        /// Optional expected SHA-256 digest to verify before storing.
        expected_digest: Option<ChunkDigest>,
    },
    /// Read full chunk or sub-block byte range `[offset, offset + len)`.
    Get {
        /// Chunk digest.
        digest: ChunkDigest,
        /// Starting byte offset within the uncompressed chunk.
        offset: u64,
        /// Optional byte length (`None` = entire chunk from `offset`).
        len: Option<u64>,
    },
    /// Check if chunk exists locally.
    Has {
        /// Chunk digest.
        digest: ChunkDigest,
    },
    /// Epoch-guarded delete issued by GC.
    Delete {
        /// Chunk digest.
        digest: ChunkDigest,
        /// Epoch of the delete command.
        delete_epoch: u64,
        /// Minimum live epoch required to suppress deletion if chunk was recently touched.
        min_live_epoch: u64,
    },
    /// Health & capacity probe.
    HealthPing,
}

/// Binary wire metadata header for chunk server responses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ChunkWireResponse {
    /// Chunk stored successfully.
    PutOk {
        /// Verified SHA-256 digest of stored chunk.
        digest: ChunkDigest,
        /// Raw uncompressed byte size.
        raw_size: u64,
    },
    /// Chunk data returned in binary frame body.
    GetOk {
        /// Chunk digest.
        digest: ChunkDigest,
    },
    /// Existence check result.
    HasOk {
        /// True if present locally.
        exists: bool,
    },
    /// Epoch-guarded delete result.
    DeleteOk {
        /// True if deleted from disk.
        deleted: bool,
    },
    /// Health ping response.
    HealthOk {
        /// Chunk node ID.
        node_id: ChunkNodeId,
        /// Smoothed health score.
        health_score: f64,
        /// Free bytes on underlying volume.
        free_bytes: u64,
    },
    /// Chunk operation failed.
    Err(FsError),
}
