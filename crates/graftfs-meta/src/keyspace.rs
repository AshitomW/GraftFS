//! Lexicographically sortable keyspace encoding (Repository pattern) for `FsMetadataStateMachine`.

use graftfs_proto::{ChunkDigest, ChunkMeta, CrossShardTxnState, Dentry, Extent, Inode, InodeId};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::ops::Bound;

const PREFIX_INODE: u8 = 0x01;
const PREFIX_DENTRY: u8 = 0x02;
const PREFIX_EXTENT: u8 = 0x03;
const PREFIX_CHUNK: u8 = 0x04;
const PREFIX_TXN: u8 = 0x06;
const PREFIX_SYS: u8 = 0x07;

const SYS_NEXT_INO: &[u8] = b"next_ino";
const SYS_GC_EPOCH: &[u8] = b"gc_epoch";

/// Deterministic key-value repository backing `FsMetadataStateMachine`.
#[derive(Debug, Clone, Default)]
pub struct MetaKeySpace {
    pub(crate) map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MetaKeySpace {
    /// Creates an empty metadata keyspace.
    pub fn new() -> Self {
        Self {
            map: BTreeMap::new(),
        }
    }

    /// Encodes `[0x01][ino: u64 BE]`.
    pub fn inode_key(ino: InodeId) -> Vec<u8> {
        let mut k = Vec::with_capacity(9);
        k.push(PREFIX_INODE);
        k.extend_from_slice(&ino.to_be_bytes());
        k
    }

    /// Encodes `[0x02][parent_ino: u64 BE][name]`.
    pub fn dentry_key(parent: InodeId, name: &str) -> Vec<u8> {
        let mut k = Vec::with_capacity(9 + name.len());
        k.push(PREFIX_DENTRY);
        k.extend_from_slice(&parent.to_be_bytes());
        k.extend_from_slice(name.as_bytes());
        k
    }

    /// Encodes prefix `[0x02][parent_ino: u64 BE]` for scanning a directory's entries.
    pub fn dentry_prefix(parent: InodeId) -> Vec<u8> {
        let mut k = Vec::with_capacity(9);
        k.push(PREFIX_DENTRY);
        k.extend_from_slice(&parent.to_be_bytes());
        k
    }

    /// Encodes `[0x03][ino: u64 BE][file_offset: u64 BE]`.
    pub fn extent_key(ino: InodeId, file_offset: u64) -> Vec<u8> {
        let mut k = Vec::with_capacity(17);
        k.push(PREFIX_EXTENT);
        k.extend_from_slice(&ino.to_be_bytes());
        k.extend_from_slice(&file_offset.to_be_bytes());
        k
    }

    /// Encodes prefix `[0x03][ino: u64 BE]` for scanning a file's extents.
    pub fn extent_prefix(ino: InodeId) -> Vec<u8> {
        let mut k = Vec::with_capacity(9);
        k.push(PREFIX_EXTENT);
        k.extend_from_slice(&ino.to_be_bytes());
        k
    }

    /// Encodes `[0x04][digest: 32B]`.
    pub fn chunk_key(digest: &ChunkDigest) -> Vec<u8> {
        let mut k = Vec::with_capacity(33);
        k.push(PREFIX_CHUNK);
        k.extend_from_slice(digest);
        k
    }

    /// Encodes `[0x06][txn_id: u64 BE]`.
    pub fn txn_key(txn_id: u64) -> Vec<u8> {
        let mut k = Vec::with_capacity(9);
        k.push(PREFIX_TXN);
        k.extend_from_slice(&txn_id.to_be_bytes());
        k
    }

    /// Encodes `[0x07][sys_name]`.
    pub fn sys_key(name: &[u8]) -> Vec<u8> {
        let mut k = Vec::with_capacity(1 + name.len());
        k.push(PREFIX_SYS);
        k.extend_from_slice(name);
        k
    }

    fn get_typed<T: DeserializeOwned>(&self, key: &[u8]) -> Option<T> {
        self.map
            .get(key)
            .and_then(|bytes| serde_json::from_slice(bytes).ok())
    }

    fn put_typed<T: Serialize>(&mut self, key: Vec<u8>, value: &T) {
        if let Ok(bytes) = serde_json::to_vec(value) {
            self.map.insert(key, bytes);
        }
    }

    fn prefix_range(&self, prefix: &[u8]) -> Vec<(&[u8], &[u8])> {
        let mut end = prefix.to_vec();
        let mut carried = false;
        for b in end.iter_mut().rev() {
            if *b < u8::MAX {
                *b += 1;
                carried = true;
                break;
            }
            *b = 0;
        }
        let upper = if carried {
            Bound::Excluded(end.as_slice())
        } else {
            Bound::Unbounded
        };
        self.map
            .range::<[u8], _>((Bound::Included(prefix), upper))
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect()
    }

    /// Fetches an inode by ID.
    pub fn get_inode(&self, ino: InodeId) -> Option<Inode> {
        self.get_typed(&Self::inode_key(ino))
    }

    /// Inserts or updates an inode.
    pub fn put_inode(&mut self, inode: &Inode) {
        self.put_typed(Self::inode_key(inode.ino), inode);
    }

    /// Deletes an inode.
    pub fn delete_inode(&mut self, ino: InodeId) {
        self.map.remove(&Self::inode_key(ino));
    }

    /// Fetches a directory entry.
    pub fn get_dentry(&self, parent: InodeId, name: &str) -> Option<Dentry> {
        self.get_typed(&Self::dentry_key(parent, name))
    }

    /// Inserts or updates a directory entry.
    pub fn put_dentry(&mut self, dentry: &Dentry) {
        self.put_typed(Self::dentry_key(dentry.parent_ino, &dentry.name), dentry);
    }

    /// Deletes a directory entry.
    pub fn delete_dentry(&mut self, parent: InodeId, name: &str) {
        self.map.remove(&Self::dentry_key(parent, name));
    }

    /// Lists all directory entries under `parent` in lexicographical order.
    pub fn list_dentries(&self, parent: InodeId) -> Vec<Dentry> {
        let prefix = Self::dentry_prefix(parent);
        self.prefix_range(&prefix)
            .into_iter()
            .filter_map(|(_, v)| serde_json::from_slice::<Dentry>(v).ok())
            .collect()
    }

    /// Inserts or updates an extent.
    pub fn put_extent(&mut self, ino: InodeId, extent: &Extent) {
        self.put_typed(Self::extent_key(ino, extent.file_offset), extent);
    }

    /// Deletes an extent at `(ino, file_offset)`.
    pub fn delete_extent(&mut self, ino: InodeId, file_offset: u64) {
        self.map.remove(&Self::extent_key(ino, file_offset));
    }

    /// Lists all extents of `ino` ordered by `file_offset`.
    pub fn list_extents(&self, ino: InodeId) -> Vec<Extent> {
        let prefix = Self::extent_prefix(ino);
        self.prefix_range(&prefix)
            .into_iter()
            .filter_map(|(_, v)| serde_json::from_slice::<Extent>(v).ok())
            .collect()
    }

    /// Fetches chunk metadata by digest.
    pub fn get_chunk(&self, digest: &ChunkDigest) -> Option<ChunkMeta> {
        self.get_typed(&Self::chunk_key(digest))
    }

    /// Inserts or updates chunk metadata.
    pub fn put_chunk(&mut self, digest: &ChunkDigest, meta: &ChunkMeta) {
        self.put_typed(Self::chunk_key(digest), meta);
    }

    /// Deletes chunk metadata.
    pub fn delete_chunk(&mut self, digest: &ChunkDigest) {
        self.map.remove(&Self::chunk_key(digest));
    }

    /// Iterates all `(ChunkDigest, ChunkMeta)` entries.
    pub fn list_chunks(&self) -> Vec<(ChunkDigest, ChunkMeta)> {
        self.prefix_range(&[PREFIX_CHUNK])
            .into_iter()
            .filter_map(|(k, v)| {
                let d: ChunkDigest = k.get(1..33)?.try_into().ok()?;
                let m: ChunkMeta = serde_json::from_slice(v).ok()?;
                Some((d, m))
            })
            .collect()
    }

    /// Fetches a cross-shard transaction record.
    pub fn get_txn(&self, txn_id: u64) -> Option<CrossShardTxnState> {
        self.get_typed(&Self::txn_key(txn_id))
    }

    /// Persists a cross-shard transaction record.
    pub fn put_txn(&mut self, txn: &CrossShardTxnState) {
        self.put_typed(Self::txn_key(txn.txn_id), txn);
    }

    /// Lists all active cross-shard transactions.
    pub fn list_txns(&self) -> Vec<CrossShardTxnState> {
        self.prefix_range(&[PREFIX_TXN])
            .into_iter()
            .filter_map(|(_, v)| serde_json::from_slice(v).ok())
            .collect()
    }

    /// Counts all inodes currently stored.
    pub fn inode_count(&self) -> usize {
        self.prefix_range(&[PREFIX_INODE]).len()
    }

    /// Reads the monotonic `next_ino` counter.
    pub fn next_ino(&self) -> u64 {
        self.get_typed(&Self::sys_key(SYS_NEXT_INO)).unwrap_or(2)
    }

    /// Updates the monotonic `next_ino` counter.
    pub fn set_next_ino(&mut self, val: u64) {
        self.put_typed(Self::sys_key(SYS_NEXT_INO), &val);
    }

    /// Reads the cluster GC epoch counter.
    pub fn gc_epoch(&self) -> u64 {
        self.get_typed(&Self::sys_key(SYS_GC_EPOCH)).unwrap_or(1)
    }

    /// Updates the cluster GC epoch counter.
    pub fn set_gc_epoch(&mut self, val: u64) {
        self.put_typed(Self::sys_key(SYS_GC_EPOCH), &val);
    }
}
