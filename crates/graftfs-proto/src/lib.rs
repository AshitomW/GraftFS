//! Shared protocol types, errors, compression codecs, and binary wire framing for GraftFS.

pub mod b64;
pub mod codec;
pub mod error;
pub mod types;
pub mod wire;

pub use codec::{StorageCodec, compress_adaptive, decompress_with_codec};
pub use error::{FsError, FsResult};
pub use types::{
    ChunkDigest, ChunkMeta, ChunkNodeId, ChunkNodeInfo, ChunkState, ChunkWireRequest,
    ChunkWireResponse, CrossShardTxnPhase, CrossShardTxnState, DEFAULT_CHUNK_SIZE,
    DEFAULT_SUBBLOCK_SIZE, Dentry, Extent, ExtentWrite, FileKind, GcTombstone, INLINE_THRESHOLD,
    Inode, InodeId, MetaCommand, MetaReadRequest, MetaReadResponse, MetaResponse, MetaShardStats,
    MetaWireRequest, MetaWireResponse, ROOT_INODE, ReadMode,
};
pub use wire::{Frame, FrameHeader, Opcode, read_frame, write_frame};
