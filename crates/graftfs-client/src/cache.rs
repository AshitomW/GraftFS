//! TTL-bounded metadata lookup and inode cache with explicit mutation invalidation.

use graft_multigroup::GroupId;
use graftfs_proto::{ChunkDigest, ChunkNodeId, Extent, Inode, InodeId};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::time::{Duration, Instant};

type CachedFileExtents = (
    GroupId,
    Inode,
    Vec<Extent>,
    HashMap<ChunkDigest, Vec<ChunkNodeId>>,
);

fn normalize_path(path: &str) -> String {
    let mut out = String::new();
    for part in path.split('/').filter(|p| !p.is_empty() && *p != ".") {
        out.push('/');
        out.push_str(part);
    }
    if out.is_empty() {
        out.push('/');
    }
    out
}

/// Client-side cache for `(parent_ino, name) -> child_ino`, `ino -> Inode`, and file extents.
pub struct MetadataCache {
    ttl: Duration,
    dentries: RwLock<HashMap<(InodeId, String), (InodeId, Instant)>>,
    inodes: RwLock<HashMap<InodeId, (Inode, Instant)>>,
    extents: RwLock<HashMap<String, (CachedFileExtents, Instant)>>,
}

impl MetadataCache {
    /// Creates a metadata cache with the specified TTL (`Duration::ZERO` disables caching).
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            dentries: RwLock::new(HashMap::new()),
            inodes: RwLock::new(HashMap::new()),
            extents: RwLock::new(HashMap::new()),
        }
    }

    /// Retrieves a cached child inode ID if present and unexpired.
    pub fn get_dentry(&self, parent: InodeId, name: &str) -> Option<InodeId> {
        if self.ttl.is_zero() {
            return None;
        }
        let guard = self.dentries.read();
        let (ino, inserted) = guard.get(&(parent, name.to_string()))?;
        if inserted.elapsed() <= self.ttl {
            Some(*ino)
        } else {
            None
        }
    }

    /// Caches a `(parent, name) -> child_ino` mapping.
    pub fn put_dentry(&self, parent: InodeId, name: &str, child_ino: InodeId) {
        if !self.ttl.is_zero() {
            self.dentries
                .write()
                .insert((parent, name.to_string()), (child_ino, Instant::now()));
        }
    }

    /// Invalidates a cached dentry entry.
    pub fn invalidate_dentry(&self, parent: InodeId, name: &str) {
        self.dentries.write().remove(&(parent, name.to_string()));
    }

    /// Retrieves a cached inode if present and unexpired.
    pub fn get_inode(&self, ino: InodeId) -> Option<Inode> {
        if self.ttl.is_zero() {
            return None;
        }
        let guard = self.inodes.read();
        let (inode, inserted) = guard.get(&ino)?;
        if inserted.elapsed() <= self.ttl {
            Some(inode.clone())
        } else {
            None
        }
    }

    /// Caches an inode.
    pub fn put_inode(&self, inode: &Inode) {
        if !self.ttl.is_zero() {
            self.inodes
                .write()
                .insert(inode.ino, (inode.clone(), Instant::now()));
        }
    }

    /// Invalidates a cached inode.
    pub fn invalidate_inode(&self, ino: InodeId) {
        self.inodes.write().remove(&ino);
    }

    /// Retrieves cached `(group_id, inode, extents, chunk_replicas)` for `path` if unexpired.
    pub fn get_file_extents(&self, path: &str) -> Option<CachedFileExtents> {
        if self.ttl.is_zero() {
            return None;
        }
        let key = normalize_path(path);
        let guard = self.extents.read();
        let (entry, inserted) = guard.get(&key)?;
        if inserted.elapsed() <= self.ttl {
            Some(entry.clone())
        } else {
            None
        }
    }

    /// Caches resolved `(group_id, inode, extents, chunk_replicas)` for `path`.
    pub fn put_file_extents(
        &self,
        path: &str,
        gid: GroupId,
        inode: Inode,
        extents: Vec<Extent>,
        replicas: HashMap<ChunkDigest, Vec<ChunkNodeId>>,
    ) {
        if !self.ttl.is_zero() {
            let key = normalize_path(path);
            self.extents
                .write()
                .insert(key, ((gid, inode, extents, replicas), Instant::now()));
        }
    }

    /// Invalidates cached extents for `path`.
    pub fn invalidate_extents(&self, path: &str) {
        if !self.ttl.is_zero() {
            self.extents.write().remove(&normalize_path(path));
        }
    }

    /// Clears all cached file extents.
    pub fn clear_extents(&self) {
        self.extents.write().clear();
    }

    /// Clears all cached entries.
    pub fn clear(&self) {
        self.dentries.write().clear();
        self.inodes.write().clear();
        self.extents.write().clear();
    }
}
