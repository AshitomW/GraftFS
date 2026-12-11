//! Typed in-memory keyspace repository backing `FsMetadataStateMachine`.

use graftfs_proto::{ChunkDigest, ChunkMeta, CrossShardTxnState, Dentry, Extent, Inode, InodeId};
use std::collections::BTreeMap;
use std::ops::Bound;

const PREFIX_INODE: u8 = 0x01;
const PREFIX_DENTRY: u8 = 0x02;
const PREFIX_EXTENT: u8 = 0x03;
const PREFIX_CHUNK: u8 = 0x04;
const PREFIX_TXN: u8 = 0x06;
const PREFIX_SYS: u8 = 0x07;

/// Deterministic typed metadata repository backing `FsMetadataStateMachine`.
#[derive(Debug, Clone)]
pub struct MetaKeySpace {
    pub(crate) inodes: BTreeMap<InodeId, Inode>,
    pub(crate) dentries: BTreeMap<InodeId, BTreeMap<String, Dentry>>,
    pub(crate) extents: BTreeMap<InodeId, BTreeMap<u64, Extent>>,
    pub(crate) chunks: BTreeMap<ChunkDigest, ChunkMeta>,
    pub(crate) txns: BTreeMap<u64, CrossShardTxnState>,
    pub(crate) next_ino: InodeId,
    pub(crate) gc_epoch: u64,
}

impl Default for MetaKeySpace {
    fn default() -> Self {
        Self::new()
    }
}

impl MetaKeySpace {
    /// Creates an empty metadata keyspace.
    pub fn new() -> Self {
        Self {
            inodes: BTreeMap::new(),
            dentries: BTreeMap::new(),
            extents: BTreeMap::new(),
            chunks: BTreeMap::new(),
            txns: BTreeMap::new(),
            next_ino: 2,
            gc_epoch: 1,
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

    /// Fetches an inode by ID.
    pub fn get_inode(&self, ino: InodeId) -> Option<Inode> {
        self.inodes.get(&ino).cloned()
    }

    /// Returns a borrowed reference to an inode by ID.
    pub fn get_inode_ref(&self, ino: InodeId) -> Option<&Inode> {
        self.inodes.get(&ino)
    }

    /// Inserts or updates an inode.
    pub fn put_inode(&mut self, inode: &Inode) {
        self.inodes.insert(inode.ino, inode.clone());
    }

    /// Deletes an inode.
    pub fn delete_inode(&mut self, ino: InodeId) {
        self.inodes.remove(&ino);
    }

    /// Fetches a directory entry.
    pub fn get_dentry(&self, parent: InodeId, name: &str) -> Option<Dentry> {
        self.dentries.get(&parent)?.get(name).cloned()
    }

    /// Inserts or updates a directory entry.
    pub fn put_dentry(&mut self, dentry: &Dentry) {
        self.dentries
            .entry(dentry.parent_ino)
            .or_default()
            .insert(dentry.name.clone(), dentry.clone());
    }

    /// Deletes a directory entry and prunes empty directory maps.
    pub fn delete_dentry(&mut self, parent: InodeId, name: &str) {
        if let Some(dir) = self.dentries.get_mut(&parent) {
            dir.remove(name);
            if dir.is_empty() {
                self.dentries.remove(&parent);
            }
        }
    }

    /// Returns `true` when directory `parent` has no child entries in `O(1)` time.
    pub fn is_dir_empty(&self, parent: InodeId) -> bool {
        self.dentries.get(&parent).is_none_or(BTreeMap::is_empty)
    }

    /// Lists all directory entries under `parent` in lexicographical order.
    pub fn list_dentries(&self, parent: InodeId) -> Vec<Dentry> {
        self.dentries
            .get(&parent)
            .map(|dir| dir.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Returns a bounded page of directory entries after `cursor` plus `has_more`.
    pub fn list_dentries_page(
        &self,
        parent: InodeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> (Vec<Dentry>, bool) {
        let Some(dir) = self.dentries.get(&parent) else {
            return (Vec::new(), false);
        };
        let max = limit.max(1);
        let mut entries = Vec::with_capacity(max.min(dir.len()));
        let mut iter = match cursor {
            Some(c) => dir.range::<str, _>((Bound::Excluded(c), Bound::Unbounded)),
            None => dir.range::<str, _>(..),
        };
        for (_, dentry) in iter.by_ref().take(max) {
            entries.push(dentry.clone());
        }
        let has_more = iter.next().is_some();
        (entries, has_more)
    }

    /// Inserts or updates an extent.
    pub fn put_extent(&mut self, ino: InodeId, extent: &Extent) {
        self.extents
            .entry(ino)
            .or_default()
            .insert(extent.file_offset, extent.clone());
    }

    /// Deletes an extent at `(ino, file_offset)`.
    pub fn delete_extent(&mut self, ino: InodeId, file_offset: u64) {
        if let Some(map) = self.extents.get_mut(&ino) {
            map.remove(&file_offset);
            if map.is_empty() {
                self.extents.remove(&ino);
            }
        }
    }

    /// Removes and returns all extents for `ino` in `O(1)` map lookup.
    pub fn delete_all_extents(&mut self, ino: InodeId) -> Vec<Extent> {
        self.extents
            .remove(&ino)
            .map(|m| m.into_values().collect())
            .unwrap_or_default()
    }

    /// Lists all extents of `ino` ordered by `file_offset`.
    pub fn list_extents(&self, ino: InodeId) -> Vec<Extent> {
        self.extents
            .get(&ino)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Lists extents overlapping `[offset, offset + len)` in ascending `file_offset` order.
    pub fn list_overlapping_extents(&self, ino: InodeId, offset: u64, len: u64) -> Vec<Extent> {
        let Some(map) = self.extents.get(&ino) else {
            return Vec::new();
        };
        if len == 0 {
            return Vec::new();
        }
        let end = offset.saturating_add(len);
        let mut out = Vec::new();
        for (&file_off, ext) in map.range(..end) {
            if file_off.saturating_add(ext.len) > offset {
                out.push(ext.clone());
            }
        }
        out
    }

    /// Fetches chunk metadata by digest.
    pub fn get_chunk(&self, digest: &ChunkDigest) -> Option<ChunkMeta> {
        self.chunks.get(digest).cloned()
    }

    /// Returns a borrowed reference to chunk metadata by digest.
    pub fn get_chunk_ref(&self, digest: &ChunkDigest) -> Option<&ChunkMeta> {
        self.chunks.get(digest)
    }

    /// Inserts or updates chunk metadata.
    pub fn put_chunk(&mut self, digest: &ChunkDigest, meta: &ChunkMeta) {
        self.chunks.insert(*digest, meta.clone());
    }

    /// Deletes chunk metadata.
    pub fn delete_chunk(&mut self, digest: &ChunkDigest) {
        self.chunks.remove(digest);
    }

    /// Iterates all chunk metadata entries without cloning.
    pub fn chunks_iter(&self) -> impl Iterator<Item = (&ChunkDigest, &ChunkMeta)> {
        self.chunks.iter()
    }

    /// Iterates all `(ChunkDigest, ChunkMeta)` entries.
    pub fn list_chunks(&self) -> Vec<(ChunkDigest, ChunkMeta)> {
        self.chunks.iter().map(|(&d, m)| (d, m.clone())).collect()
    }

    /// Fetches a cross-shard transaction record.
    pub fn get_txn(&self, txn_id: u64) -> Option<CrossShardTxnState> {
        self.txns.get(&txn_id).cloned()
    }

    /// Persists a cross-shard transaction record.
    pub fn put_txn(&mut self, txn: &CrossShardTxnState) {
        self.txns.insert(txn.txn_id, txn.clone());
    }

    /// Iterates all cross-shard transaction records without allocating a `Vec`.
    pub fn txns_iter(&self) -> impl Iterator<Item = &CrossShardTxnState> {
        self.txns.values()
    }

    /// Lists all active cross-shard transactions.
    pub fn list_txns(&self) -> Vec<CrossShardTxnState> {
        self.txns.values().cloned().collect()
    }

    /// Counts all inodes currently stored in `O(1)` time.
    pub fn inode_count(&self) -> usize {
        self.inodes.len()
    }

    /// Reads the monotonic `next_ino` counter.
    pub fn next_ino(&self) -> u64 {
        self.next_ino
    }

    /// Updates the monotonic `next_ino` counter.
    pub fn set_next_ino(&mut self, val: u64) {
        self.next_ino = val;
    }

    /// Reads the cluster GC epoch counter.
    pub fn gc_epoch(&self) -> u64 {
        self.gc_epoch
    }

    /// Updates the cluster GC epoch counter.
    pub fn set_gc_epoch(&mut self, val: u64) {
        self.gc_epoch = val;
    }
}
