//! Deterministic filesystem metadata state machine implementing `graft_node::StateMachine`.

use crate::keyspace::MetaKeySpace;
use graft_blob::BlobDigest;
use graft_node::StateMachine;
use graftfs_proto::{
    ChunkDigest, ChunkMeta, ChunkNodeId, ChunkState, CrossShardTxnPhase, CrossShardTxnState,
    Dentry, Extent, ExtentWrite, FileKind, FsError, FsResult, GcTombstone, INLINE_THRESHOLD, Inode,
    InodeId, MetaCommand, MetaReadRequest, MetaReadResponse, MetaResponse, MetaShardStats,
    ROOT_INODE,
};
use std::any::Any;
use std::collections::{BTreeMap, HashSet};

const SNAP_MAGIC: [u8; 2] = *b"GM";
const SNAP_VERSION: u8 = 1;

/// Replicated filesystem metadata state machine supporting inline small files,
/// chunked extents, CoW clones/snapshots, two-phase epoch GC, and cross-shard 2PC rename.
#[derive(Debug, Clone)]
pub struct FsMetadataStateMachine {
    ks: MetaKeySpace,
}

impl Default for FsMetadataStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

impl FsMetadataStateMachine {
    /// Creates a new filesystem metadata state machine initialized with `ROOT_INODE = 1`.
    pub fn new() -> Self {
        let mut ks = MetaKeySpace::new();
        ks.put_inode(&Inode {
            ino: ROOT_INODE,
            kind: FileKind::Directory,
            mode: 0o755,
            size: 0,
            generation: 1,
            nlink: 2,
            ctime_ns: 0,
            mtime_ns: 0,
            inline_data: None,
            immutable_snap: false,
        });
        ks.set_next_ino(ROOT_INODE + 1);
        ks.set_gc_epoch(1);
        Self { ks }
    }

    fn validate_name(name: &str) -> FsResult<()> {
        if name.is_empty() || name == "." || name == ".." || name.contains('/') {
            return Err(FsError::InvalidArgument(format!(
                "invalid entry name: '{name}'"
            )));
        }
        Ok(())
    }

    fn alloc_ino(&mut self) -> InodeId {
        let ino = self.ks.next_ino();
        self.ks.set_next_ino(ino + 1);
        ino
    }

    fn is_dentry_locked(&self, parent: InodeId, name: &str) -> bool {
        self.ks.list_txns().into_iter().any(|txn| {
            txn.phase == CrossShardTxnPhase::Prepared
                && txn.src_parent == parent
                && txn.src_name == name
        })
    }

    fn bump_chunk_ref(&mut self, digest: ChunkDigest, raw_size: u32, replicas: &[ChunkNodeId]) {
        let updated = match self.ks.get_chunk(&digest) {
            Some(mut meta) => {
                meta.refcount = meta.refcount.saturating_add(1);
                meta.state = ChunkState::Live;
                meta.quarantined_epoch = None;
                meta.quarantined_at_ns = None;
                if meta.replicas.is_empty() && !replicas.is_empty() {
                    meta.replicas = replicas.to_vec();
                } else {
                    for &r in replicas {
                        if !meta.replicas.contains(&r) {
                            meta.replicas.push(r);
                        }
                    }
                }
                meta
            }
            None => ChunkMeta {
                raw_size,
                refcount: 1,
                replicas: replicas.to_vec(),
                state: ChunkState::Live,
                quarantined_epoch: None,
                quarantined_at_ns: None,
            },
        };
        self.ks.put_chunk(&digest, &updated);
    }

    fn drop_chunk_ref(&mut self, digest: ChunkDigest, now_ns: u64) {
        let Some(mut meta) = self.ks.get_chunk(&digest) else {
            return;
        };
        meta.refcount = meta.refcount.saturating_sub(1);
        if meta.refcount == 0 {
            meta.state = ChunkState::Quarantined;
            meta.quarantined_epoch = Some(self.ks.gc_epoch());
            meta.quarantined_at_ns = Some(now_ns);
        }
        self.ks.put_chunk(&digest, &meta);
    }

    fn delete_file_extents(&mut self, ino: InodeId, now_ns: u64) {
        let extents = self.ks.list_extents(ino);
        for ext in extents {
            self.ks.delete_extent(ino, ext.file_offset);
            self.drop_chunk_ref(ext.chunk_digest, now_ns);
        }
    }

    /// Executes a deterministic metadata command directly against the state machine.
    pub fn apply_command(&mut self, cmd: MetaCommand) -> MetaResponse {
        match self.execute_inner(cmd) {
            Ok(resp) => resp,
            Err(err) => MetaResponse::Err(err),
        }
    }

    fn execute_inner(&mut self, cmd: MetaCommand) -> FsResult<MetaResponse> {
        match cmd {
            MetaCommand::Mkdir {
                parent,
                name,
                mode,
                now_ns,
            } => {
                Self::validate_name(&name)?;
                let mut parent_inode = self
                    .ks
                    .get_inode(parent)
                    .ok_or_else(|| FsError::NotFound(format!("parent inode {parent}")))?;
                if parent_inode.kind != FileKind::Directory {
                    return Err(FsError::NotADirectory(format!("inode {parent}")));
                }
                if parent_inode.immutable_snap {
                    return Err(FsError::InvalidArgument(
                        "directory snapshot is immutable".into(),
                    ));
                }
                if self.ks.get_dentry(parent, &name).is_some() {
                    return Err(FsError::AlreadyExists(name));
                }

                let ino = self.alloc_ino();
                let dir_inode = Inode {
                    ino,
                    kind: FileKind::Directory,
                    mode,
                    size: 0,
                    generation: 1,
                    nlink: 2,
                    ctime_ns: now_ns,
                    mtime_ns: now_ns,
                    inline_data: None,
                    immutable_snap: false,
                };
                self.ks.put_inode(&dir_inode);
                self.ks.put_dentry(&Dentry {
                    parent_ino: parent,
                    name,
                    child_ino: ino,
                    kind: FileKind::Directory,
                });
                parent_inode.nlink = parent_inode.nlink.saturating_add(1);
                parent_inode.mtime_ns = now_ns;
                self.ks.put_inode(&parent_inode);
                Ok(MetaResponse::Inode(dir_inode))
            }

            MetaCommand::CreateFile {
                parent,
                name,
                mode,
                now_ns,
            } => self.create_regular_file(parent, name, mode, now_ns, Some(Vec::new())),

            MetaCommand::PutInline {
                parent,
                name,
                data,
                mode,
                now_ns,
            } => {
                Self::validate_name(&name)?;
                if data.len() > INLINE_THRESHOLD {
                    return Err(FsError::InvalidArgument(format!(
                        "inline data {} exceeds limit {INLINE_THRESHOLD}",
                        data.len()
                    )));
                }
                if let Some(dentry) = self.ks.get_dentry(parent, &name) {
                    let mut inode = self
                        .ks
                        .get_inode(dentry.child_ino)
                        .ok_or_else(|| FsError::NotFound(format!("inode {}", dentry.child_ino)))?;
                    if inode.kind == FileKind::Directory {
                        return Err(FsError::IsADirectory(name));
                    }
                    if inode.immutable_snap {
                        return Err(FsError::InvalidArgument(
                            "snapshot file is immutable".into(),
                        ));
                    }
                    self.delete_file_extents(inode.ino, now_ns);
                    inode.size = data.len() as u64;
                    inode.inline_data = Some(data);
                    inode.generation = inode.generation.saturating_add(1);
                    inode.mtime_ns = now_ns;
                    self.ks.put_inode(&inode);
                    Ok(MetaResponse::Inode(inode))
                } else {
                    self.create_regular_file(parent, name, mode, now_ns, Some(data))
                }
            }

            MetaCommand::CommitExtents {
                ino,
                expected_gen,
                new_size,
                extents,
                replace_all,
                now_ns,
            } => {
                let mut inode = self
                    .ks
                    .get_inode(ino)
                    .ok_or_else(|| FsError::NotFound(format!("inode {ino}")))?;
                if inode.kind != FileKind::Regular {
                    return Err(FsError::IsADirectory(format!("inode {ino}")));
                }
                if inode.immutable_snap {
                    return Err(FsError::InvalidArgument(
                        "snapshot file is immutable".into(),
                    ));
                }
                if let Some(exp) = expected_gen
                    && exp != inode.generation
                {
                    return Err(FsError::GenerationMismatch {
                        expected: exp,
                        actual: inode.generation,
                    });
                }

                if replace_all {
                    self.delete_file_extents(ino, now_ns);
                    for ew in &extents {
                        self.bump_chunk_ref(
                            ew.extent.chunk_digest,
                            ew.chunk_raw_size,
                            &ew.replicas,
                        );
                        self.ks.put_extent(ino, &ew.extent);
                    }
                } else {
                    for ew in &extents {
                        self.patch_single_extent(ino, ew, now_ns);
                    }
                }

                inode.inline_data = None;
                inode.size = new_size;
                inode.generation = inode.generation.saturating_add(1);
                inode.mtime_ns = now_ns;
                self.ks.put_inode(&inode);
                Ok(MetaResponse::Inode(inode))
            }

            MetaCommand::Truncate {
                ino,
                expected_gen,
                new_size,
                now_ns,
            } => {
                let mut inode = self
                    .ks
                    .get_inode(ino)
                    .ok_or_else(|| FsError::NotFound(format!("inode {ino}")))?;
                if inode.kind != FileKind::Regular {
                    return Err(FsError::IsADirectory(format!("inode {ino}")));
                }
                if inode.immutable_snap {
                    return Err(FsError::InvalidArgument(
                        "snapshot file is immutable".into(),
                    ));
                }
                if let Some(exp) = expected_gen
                    && exp != inode.generation
                {
                    return Err(FsError::GenerationMismatch {
                        expected: exp,
                        actual: inode.generation,
                    });
                }

                if let Some(ref mut inline) = inode.inline_data {
                    if (new_size as usize) <= INLINE_THRESHOLD {
                        inline.resize(new_size as usize, 0);
                    } else {
                        inode.inline_data = None;
                    }
                } else {
                    let existing = self.ks.list_extents(ino);
                    for mut ext in existing {
                        let ext_end = ext.file_offset.saturating_add(ext.len);
                        if ext.file_offset >= new_size {
                            self.ks.delete_extent(ino, ext.file_offset);
                            self.drop_chunk_ref(ext.chunk_digest, now_ns);
                        } else if ext_end > new_size {
                            ext.len = new_size - ext.file_offset;
                            self.ks.put_extent(ino, &ext);
                        }
                    }
                }

                inode.size = new_size;
                inode.generation = inode.generation.saturating_add(1);
                inode.mtime_ns = now_ns;
                self.ks.put_inode(&inode);
                Ok(MetaResponse::Inode(inode))
            }

            MetaCommand::Unlink {
                parent,
                name,
                now_ns,
            } => {
                Self::validate_name(&name)?;
                if self.is_dentry_locked(parent, &name) {
                    return Err(FsError::Overloaded(
                        "entry locked by in-flight cross-shard rename".into(),
                    ));
                }
                let dentry = self
                    .ks
                    .get_dentry(parent, &name)
                    .ok_or_else(|| FsError::NotFound(name.clone()))?;
                if dentry.kind == FileKind::Directory {
                    return Err(FsError::IsADirectory(name));
                }

                self.ks.delete_dentry(parent, &name);
                if let Some(mut inode) = self.ks.get_inode(dentry.child_ino) {
                    inode.nlink = inode.nlink.saturating_sub(1);
                    if inode.nlink == 0 {
                        self.delete_file_extents(inode.ino, now_ns);
                        self.ks.delete_inode(inode.ino);
                    } else {
                        inode.mtime_ns = now_ns;
                        self.ks.put_inode(&inode);
                    }
                }
                Ok(MetaResponse::Ok)
            }

            MetaCommand::Rmdir { parent, name } => {
                Self::validate_name(&name)?;
                if self.is_dentry_locked(parent, &name) {
                    return Err(FsError::Overloaded(
                        "directory locked by in-flight cross-shard rename".into(),
                    ));
                }
                let dentry = self
                    .ks
                    .get_dentry(parent, &name)
                    .ok_or_else(|| FsError::NotFound(name.clone()))?;
                if dentry.kind != FileKind::Directory {
                    return Err(FsError::NotADirectory(name));
                }
                if !self.ks.list_dentries(dentry.child_ino).is_empty() {
                    return Err(FsError::NotEmpty(name));
                }
                self.ks.delete_dentry(parent, &name);
                self.ks.delete_inode(dentry.child_ino);
                if let Some(mut p_inode) = self.ks.get_inode(parent) {
                    p_inode.nlink = p_inode.nlink.saturating_sub(1).max(2);
                    self.ks.put_inode(&p_inode);
                }
                Ok(MetaResponse::Ok)
            }

            MetaCommand::Rename {
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                now_ns,
            } => {
                Self::validate_name(&src_name)?;
                Self::validate_name(&dst_name)?;
                if self.is_dentry_locked(src_parent, &src_name) {
                    return Err(FsError::Overloaded(
                        "source entry locked by cross-shard rename".into(),
                    ));
                }
                let src = self
                    .ks
                    .get_dentry(src_parent, &src_name)
                    .ok_or_else(|| FsError::NotFound(src_name.clone()))?;
                let dst_parent_inode = self
                    .ks
                    .get_inode(dst_parent)
                    .ok_or_else(|| FsError::NotFound(format!("dst parent {dst_parent}")))?;
                if dst_parent_inode.kind != FileKind::Directory {
                    return Err(FsError::NotADirectory(format!("inode {dst_parent}")));
                }

                if src_parent == dst_parent && src_name == dst_name {
                    return Ok(MetaResponse::Ok);
                }

                if let Some(existing_dst) = self.ks.get_dentry(dst_parent, &dst_name) {
                    if existing_dst.kind == FileKind::Directory {
                        if !self.ks.list_dentries(existing_dst.child_ino).is_empty() {
                            return Err(FsError::NotEmpty(dst_name));
                        }
                        self.ks.delete_inode(existing_dst.child_ino);
                    } else if let Some(mut old_ino) = self.ks.get_inode(existing_dst.child_ino) {
                        old_ino.nlink = old_ino.nlink.saturating_sub(1);
                        if old_ino.nlink == 0 {
                            self.delete_file_extents(old_ino.ino, now_ns);
                            self.ks.delete_inode(old_ino.ino);
                        } else {
                            self.ks.put_inode(&old_ino);
                        }
                    }
                    self.ks.delete_dentry(dst_parent, &dst_name);
                }

                self.ks.delete_dentry(src_parent, &src_name);
                self.ks.put_dentry(&Dentry {
                    parent_ino: dst_parent,
                    name: dst_name,
                    child_ino: src.child_ino,
                    kind: src.kind,
                });
                Ok(MetaResponse::Ok)
            }

            MetaCommand::CowClone {
                src_ino,
                dst_parent,
                dst_name,
                now_ns,
            } => {
                Self::validate_name(&dst_name)?;
                let src = self
                    .ks
                    .get_inode(src_ino)
                    .ok_or_else(|| FsError::NotFound(format!("source inode {src_ino}")))?;
                if src.kind != FileKind::Regular {
                    return Err(FsError::IsADirectory(format!("inode {src_ino}")));
                }
                let clone = self.clone_regular_inode(&src, dst_parent, dst_name, now_ns, false)?;
                Ok(MetaResponse::Inode(clone))
            }

            MetaCommand::SnapshotDir {
                src_dir_ino,
                dst_parent,
                dst_name,
                now_ns,
            } => {
                Self::validate_name(&dst_name)?;
                let snap_root =
                    self.clone_dir_recursive(src_dir_ino, dst_parent, dst_name, now_ns)?;
                Ok(MetaResponse::Inode(snap_root))
            }

            MetaCommand::PrepareCrossShardRename {
                txn_id,
                src_parent,
                src_name,
                dst_group,
                dst_parent,
                dst_name,
            } => {
                Self::validate_name(&src_name)?;
                Self::validate_name(&dst_name)?;
                if let Some(existing) = self.ks.get_txn(txn_id) {
                    if existing.phase == CrossShardTxnPhase::Prepared {
                        let inode = self
                            .ks
                            .get_inode(existing.child_ino)
                            .ok_or_else(|| FsError::NotFound("moved inode missing".into()))?;
                        let extents = self.collect_extent_writes(inode.ino);
                        return Ok(MetaResponse::PreparedRename { inode, extents });
                    }
                    return Err(FsError::InvalidArgument(format!(
                        "txn {txn_id} already in phase {:?}",
                        existing.phase
                    )));
                }
                if self.is_dentry_locked(src_parent, &src_name) {
                    return Err(FsError::Overloaded(
                        "source entry locked by another transaction".into(),
                    ));
                }
                let dentry = self
                    .ks
                    .get_dentry(src_parent, &src_name)
                    .ok_or_else(|| FsError::NotFound(src_name.clone()))?;
                let inode = self
                    .ks
                    .get_inode(dentry.child_ino)
                    .ok_or_else(|| FsError::NotFound(format!("inode {}", dentry.child_ino)))?;
                let extents = self.collect_extent_writes(inode.ino);

                self.ks.put_txn(&CrossShardTxnState {
                    txn_id,
                    src_parent,
                    src_name,
                    child_ino: inode.ino,
                    kind: inode.kind,
                    dst_group,
                    dst_parent,
                    dst_name,
                    phase: CrossShardTxnPhase::Prepared,
                });

                Ok(MetaResponse::PreparedRename { inode, extents })
            }

            MetaCommand::CommitCrossShardRenameTarget {
                txn_id: _,
                dst_parent,
                dst_name,
                inode,
                extents,
            } => {
                Self::validate_name(&dst_name)?;
                let parent = self
                    .ks
                    .get_inode(dst_parent)
                    .ok_or_else(|| FsError::NotFound(format!("dst parent {dst_parent}")))?;
                if parent.kind != FileKind::Directory {
                    return Err(FsError::NotADirectory(format!("inode {dst_parent}")));
                }
                if let Some(existing) = self.ks.get_dentry(dst_parent, &dst_name) {
                    if existing.child_ino == inode.ino {
                        return Ok(MetaResponse::Ok);
                    }
                    if existing.kind == FileKind::Directory {
                        return Err(FsError::IsADirectory(dst_name));
                    }
                }

                // Allocate a fresh local inode if ID already exists on target shard, or preserve if unused.
                let target_ino = if self.ks.get_inode(inode.ino).is_some() {
                    self.alloc_ino()
                } else {
                    if self.ks.next_ino() <= inode.ino {
                        self.ks.set_next_ino(inode.ino + 1);
                    }
                    inode.ino
                };

                let mut moved = inode;
                moved.ino = target_ino;
                self.ks.put_inode(&moved);
                for ew in extents {
                    self.bump_chunk_ref(ew.extent.chunk_digest, ew.chunk_raw_size, &ew.replicas);
                    self.ks.put_extent(target_ino, &ew.extent);
                }
                self.ks.put_dentry(&Dentry {
                    parent_ino: dst_parent,
                    name: dst_name,
                    child_ino: target_ino,
                    kind: moved.kind,
                });
                Ok(MetaResponse::Ok)
            }

            MetaCommand::FinalizeCrossShardRename { txn_id, now_ns } => {
                let mut txn = self
                    .ks
                    .get_txn(txn_id)
                    .ok_or_else(|| FsError::NotFound(format!("txn {txn_id}")))?;
                if txn.phase == CrossShardTxnPhase::Finalized {
                    return Ok(MetaResponse::Ok);
                }
                if txn.phase != CrossShardTxnPhase::Prepared {
                    return Err(FsError::InvalidArgument(format!(
                        "cannot finalize txn {txn_id} in phase {:?}",
                        txn.phase
                    )));
                }
                self.ks.delete_dentry(txn.src_parent, &txn.src_name);
                self.delete_file_extents(txn.child_ino, now_ns);
                self.ks.delete_inode(txn.child_ino);
                txn.phase = CrossShardTxnPhase::Finalized;
                self.ks.put_txn(&txn);
                Ok(MetaResponse::Ok)
            }

            MetaCommand::AbortCrossShardRename { txn_id } => {
                if let Some(mut txn) = self.ks.get_txn(txn_id)
                    && txn.phase == CrossShardTxnPhase::Prepared
                {
                    txn.phase = CrossShardTxnPhase::Aborted;
                    self.ks.put_txn(&txn);
                }
                Ok(MetaResponse::Ok)
            }

            MetaCommand::UpdateChunkReplicas { digest, replicas } => {
                let mut meta = self
                    .ks
                    .get_chunk(&digest)
                    .ok_or_else(|| FsError::NotFound(format!("chunk {digest:?}")))?;
                meta.replicas = replicas;
                self.ks.put_chunk(&digest, &meta);
                Ok(MetaResponse::Ok)
            }

            MetaCommand::MarkChunkCorrupt { digest, bad_node } => {
                if let Some(mut meta) = self.ks.get_chunk(&digest) {
                    meta.replicas.retain(|&id| id != bad_node);
                    self.ks.put_chunk(&digest, &meta);
                }
                Ok(MetaResponse::Ok)
            }

            MetaCommand::AdvanceGcEpoch => {
                let next = self.ks.gc_epoch().saturating_add(1);
                self.ks.set_gc_epoch(next);
                Ok(MetaResponse::GcEpoch(next))
            }

            MetaCommand::ReapGcTombstones { digests } => {
                let mut reaped = 0usize;
                for digest in digests {
                    if let Some(meta) = self.ks.get_chunk(&digest)
                        && meta.refcount == 0
                        && meta.state == ChunkState::Quarantined
                    {
                        self.ks.delete_chunk(&digest);
                        reaped += 1;
                    }
                }
                Ok(MetaResponse::Reaped(reaped))
            }
        }
    }

    fn create_regular_file(
        &mut self,
        parent: InodeId,
        name: String,
        mode: u32,
        now_ns: u64,
        inline_data: Option<Vec<u8>>,
    ) -> FsResult<MetaResponse> {
        Self::validate_name(&name)?;
        let parent_inode = self
            .ks
            .get_inode(parent)
            .ok_or_else(|| FsError::NotFound(format!("parent inode {parent}")))?;
        if parent_inode.kind != FileKind::Directory {
            return Err(FsError::NotADirectory(format!("inode {parent}")));
        }
        if parent_inode.immutable_snap {
            return Err(FsError::InvalidArgument(
                "directory snapshot is immutable".into(),
            ));
        }
        if self.ks.get_dentry(parent, &name).is_some() {
            return Err(FsError::AlreadyExists(name));
        }

        let ino = self.alloc_ino();
        let size = inline_data.as_ref().map(|d| d.len() as u64).unwrap_or(0);
        let inode = Inode {
            ino,
            kind: FileKind::Regular,
            mode,
            size,
            generation: 1,
            nlink: 1,
            ctime_ns: now_ns,
            mtime_ns: now_ns,
            inline_data,
            immutable_snap: false,
        };
        self.ks.put_inode(&inode);
        self.ks.put_dentry(&Dentry {
            parent_ino: parent,
            name,
            child_ino: ino,
            kind: FileKind::Regular,
        });
        Ok(MetaResponse::Inode(inode))
    }

    fn patch_single_extent(&mut self, ino: InodeId, ew: &ExtentWrite, now_ns: u64) {
        let new_start = ew.extent.file_offset;
        let new_end = new_start.saturating_add(ew.extent.len);
        let existing = self.ks.list_extents(ino);

        for ext in existing {
            let old_start = ext.file_offset;
            let old_end = old_start.saturating_add(ext.len);
            if old_end <= new_start || old_start >= new_end {
                continue;
            }

            self.ks.delete_extent(ino, old_start);

            let has_left = old_start < new_start;
            let has_right = old_end > new_end;
            if has_left {
                let left_len = new_start - old_start;
                self.ks.put_extent(
                    ino,
                    &Extent {
                        file_offset: old_start,
                        len: left_len,
                        chunk_digest: ext.chunk_digest,
                        chunk_offset: ext.chunk_offset,
                        codec: ext.codec,
                    },
                );
            }
            if has_right {
                let shift = new_end - old_start;
                let right_len = old_end - new_end;
                self.ks.put_extent(
                    ino,
                    &Extent {
                        file_offset: new_end,
                        len: right_len,
                        chunk_digest: ext.chunk_digest,
                        chunk_offset: ext.chunk_offset.saturating_add(shift),
                        codec: ext.codec,
                    },
                );
            }
            if has_left && has_right {
                if let Some(cm) = self.ks.get_chunk(&ext.chunk_digest) {
                    let reps = cm.replicas.clone();
                    self.bump_chunk_ref(ext.chunk_digest, cm.raw_size, &reps);
                }
            } else if !has_left && !has_right {
                self.drop_chunk_ref(ext.chunk_digest, now_ns);
            }
        }

        self.bump_chunk_ref(ew.extent.chunk_digest, ew.chunk_raw_size, &ew.replicas);
        self.ks.put_extent(ino, &ew.extent);
    }

    fn collect_extent_writes(&self, ino: InodeId) -> Vec<ExtentWrite> {
        self.ks
            .list_extents(ino)
            .into_iter()
            .map(|ext| {
                let (raw_size, replicas) = self
                    .ks
                    .get_chunk(&ext.chunk_digest)
                    .map(|cm| (cm.raw_size, cm.replicas))
                    .unwrap_or((ext.len as u32, Vec::new()));
                ExtentWrite {
                    extent: ext,
                    chunk_raw_size: raw_size,
                    replicas,
                }
            })
            .collect()
    }

    fn clone_regular_inode(
        &mut self,
        src: &Inode,
        dst_parent: InodeId,
        dst_name: String,
        now_ns: u64,
        immutable: bool,
    ) -> FsResult<Inode> {
        let parent_inode = self
            .ks
            .get_inode(dst_parent)
            .ok_or_else(|| FsError::NotFound(format!("parent inode {dst_parent}")))?;
        if parent_inode.kind != FileKind::Directory {
            return Err(FsError::NotADirectory(format!("inode {dst_parent}")));
        }
        if parent_inode.immutable_snap {
            return Err(FsError::InvalidArgument(
                "directory snapshot is immutable".into(),
            ));
        }
        if self.ks.get_dentry(dst_parent, &dst_name).is_some() {
            return Err(FsError::AlreadyExists(dst_name));
        }

        let new_ino = self.alloc_ino();
        let clone = Inode {
            ino: new_ino,
            kind: src.kind,
            mode: src.mode,
            size: src.size,
            generation: 1,
            nlink: 1,
            ctime_ns: now_ns,
            mtime_ns: now_ns,
            inline_data: src.inline_data.clone(),
            immutable_snap: immutable,
        };
        self.ks.put_inode(&clone);

        for ext in self.ks.list_extents(src.ino) {
            if let Some(cm) = self.ks.get_chunk(&ext.chunk_digest) {
                let reps = cm.replicas.clone();
                self.bump_chunk_ref(ext.chunk_digest, cm.raw_size, &reps);
            }
            self.ks.put_extent(new_ino, &ext);
        }

        self.ks.put_dentry(&Dentry {
            parent_ino: dst_parent,
            name: dst_name,
            child_ino: new_ino,
            kind: src.kind,
        });
        Ok(clone)
    }

    fn clone_dir_recursive(
        &mut self,
        src_dir_ino: InodeId,
        dst_parent: InodeId,
        dst_name: String,
        now_ns: u64,
    ) -> FsResult<Inode> {
        let src_dir = self
            .ks
            .get_inode(src_dir_ino)
            .ok_or_else(|| FsError::NotFound(format!("source dir {src_dir_ino}")))?;
        if src_dir.kind != FileKind::Directory {
            return Err(FsError::NotADirectory(format!("inode {src_dir_ino}")));
        }
        let mut parent_inode = self
            .ks
            .get_inode(dst_parent)
            .ok_or_else(|| FsError::NotFound(format!("dst parent {dst_parent}")))?;
        if parent_inode.kind != FileKind::Directory {
            return Err(FsError::NotADirectory(format!("inode {dst_parent}")));
        }
        if self.ks.get_dentry(dst_parent, &dst_name).is_some() {
            return Err(FsError::AlreadyExists(dst_name));
        }

        let new_dir_ino = self.alloc_ino();
        let mut new_dir = Inode {
            ino: new_dir_ino,
            kind: FileKind::Directory,
            mode: src_dir.mode,
            size: 0,
            generation: 1,
            nlink: 2,
            ctime_ns: now_ns,
            mtime_ns: now_ns,
            inline_data: None,
            immutable_snap: false,
        };
        self.ks.put_inode(&new_dir);
        self.ks.put_dentry(&Dentry {
            parent_ino: dst_parent,
            name: dst_name,
            child_ino: new_dir_ino,
            kind: FileKind::Directory,
        });
        parent_inode.nlink = parent_inode.nlink.saturating_add(1);
        self.ks.put_inode(&parent_inode);

        let children = self.ks.list_dentries(src_dir_ino);
        for child in children {
            if child.child_ino == new_dir_ino {
                continue;
            }
            if child.kind == FileKind::Directory {
                self.clone_dir_recursive(child.child_ino, new_dir_ino, child.name, now_ns)?;
            } else if let Some(child_inode) = self.ks.get_inode(child.child_ino) {
                self.clone_regular_inode(&child_inode, new_dir_ino, child.name, now_ns, true)?;
            }
        }

        // Freeze snapshot root directory after populating its children.
        if let Some(mut finalized) = self.ks.get_inode(new_dir_ino) {
            finalized.immutable_snap = true;
            self.ks.put_inode(&finalized);
            new_dir = finalized;
        }
        Ok(new_dir)
    }

    fn build_file_extents(&self, inode: Inode, offset: u64, len: u64) -> MetaReadResponse {
        let end = offset.saturating_add(len);
        let extents: Vec<Extent> = self
            .ks
            .list_extents(inode.ino)
            .into_iter()
            .filter(|e| {
                let e_end = e.file_offset.saturating_add(e.len);
                e_end > offset && e.file_offset < end
            })
            .collect();
        let mut seen = HashSet::with_capacity(extents.len());
        let mut chunk_replicas = Vec::with_capacity(extents.len());
        for ext in &extents {
            if seen.insert(ext.chunk_digest)
                && let Some(cm) = self.ks.get_chunk(&ext.chunk_digest)
            {
                chunk_replicas.push((ext.chunk_digest, cm.replicas));
            }
        }
        MetaReadResponse::FileExtents {
            inode,
            extents,
            chunk_replicas,
        }
    }

    /// Executes a read-only query against the current metadata state.
    pub fn query(&self, req: &MetaReadRequest) -> MetaReadResponse {
        match req {
            MetaReadRequest::Stat(ino) => match self.ks.get_inode(*ino) {
                Some(i) => MetaReadResponse::Inode(i),
                None => MetaReadResponse::Err(FsError::NotFound(format!("inode {ino}"))),
            },
            MetaReadRequest::Lookup { parent, name } => {
                let Some(dentry) = self.ks.get_dentry(*parent, name) else {
                    return MetaReadResponse::Err(FsError::NotFound(name.clone()));
                };
                match self.ks.get_inode(dentry.child_ino) {
                    Some(i) => MetaReadResponse::Inode(i),
                    None => MetaReadResponse::Err(FsError::NotFound(name.clone())),
                }
            }
            MetaReadRequest::ResolvePath(path) => match self.resolve_path(path) {
                Ok(i) => MetaReadResponse::Inode(i),
                Err(e) => MetaReadResponse::Err(e),
            },
            MetaReadRequest::ReadDir {
                dir_ino,
                cursor,
                limit,
            } => {
                let Some(dir) = self.ks.get_inode(*dir_ino) else {
                    return MetaReadResponse::Err(FsError::NotFound(format!("dir {dir_ino}")));
                };
                if dir.kind != FileKind::Directory {
                    return MetaReadResponse::Err(FsError::NotADirectory(format!(
                        "inode {dir_ino}"
                    )));
                }
                let mut entries: Vec<Dentry> = self
                    .ks
                    .list_dentries(*dir_ino)
                    .into_iter()
                    .filter(|d| match cursor {
                        Some(c) => d.name.as_str() > c.as_str(),
                        None => true,
                    })
                    .collect();
                let max = (*limit).max(1);
                let has_more = entries.len() > max;
                entries.truncate(max);
                MetaReadResponse::Entries { entries, has_more }
            }
            MetaReadRequest::GetExtents { ino, offset, len } => {
                let Some(inode) = self.ks.get_inode(*ino) else {
                    return MetaReadResponse::Err(FsError::NotFound(format!("inode {ino}")));
                };
                self.build_file_extents(inode, *offset, *len)
            }
            MetaReadRequest::ResolveAndGetExtents { path, offset, len } => {
                match self.resolve_path(path) {
                    Ok(inode) => self.build_file_extents(inode, *offset, *len),
                    Err(e) => MetaReadResponse::Err(e),
                }
            }
            MetaReadRequest::GetChunkMeta(digest) => match self.ks.get_chunk(digest) {
                Some(m) => MetaReadResponse::ChunkMeta(m),
                None => MetaReadResponse::Err(FsError::NotFound(format!("chunk {digest:?}"))),
            },
            MetaReadRequest::ListUnderReplicated {
                replication_factor,
                healthy_nodes,
            } => {
                let list = self
                    .ks
                    .list_chunks()
                    .into_iter()
                    .filter(|(_, m)| {
                        if m.state != ChunkState::Live {
                            return false;
                        }
                        let live_count = match healthy_nodes {
                            Some(live) => m.replicas.iter().filter(|id| live.contains(id)).count(),
                            None => m.replicas.len(),
                        };
                        live_count < *replication_factor
                    })
                    .collect();
                MetaReadResponse::UnderReplicated(list)
            }
            MetaReadRequest::ListReapableTombstones {
                current_epoch,
                min_age_ns,
                now_ns,
            } => {
                let list = self
                    .ks
                    .list_chunks()
                    .into_iter()
                    .filter_map(|(digest, m)| {
                        if m.state != ChunkState::Quarantined || m.refcount > 0 {
                            return None;
                        }
                        let q_epoch = m.quarantined_epoch?;
                        let q_ns = m.quarantined_at_ns?;
                        if q_epoch < *current_epoch && now_ns.saturating_sub(q_ns) >= *min_age_ns {
                            Some(GcTombstone {
                                digest,
                                epoch: q_epoch,
                                quarantined_at_ns: q_ns,
                                replicas: m.replicas,
                            })
                        } else {
                            None
                        }
                    })
                    .collect();
                MetaReadResponse::ReapableTombstones(list)
            }
            MetaReadRequest::Stats => {
                let chunks = self.ks.list_chunks();
                let live_chunk_count = chunks
                    .iter()
                    .filter(|(_, m)| m.state == ChunkState::Live)
                    .count();
                let quarantined_count = chunks.len() - live_chunk_count;
                MetaReadResponse::Stats(MetaShardStats {
                    inode_count: self.ks.inode_count(),
                    live_chunk_count,
                    quarantined_count,
                    gc_epoch: self.ks.gc_epoch(),
                })
            }
        }
    }

    fn resolve_path(&self, path: &str) -> FsResult<Inode> {
        let mut cur = self
            .ks
            .get_inode(ROOT_INODE)
            .ok_or_else(|| FsError::NotFound("root inode".into()))?;
        for part in path.split('/').filter(|p| !p.is_empty() && *p != ".") {
            if cur.kind != FileKind::Directory {
                return Err(FsError::NotADirectory(format!("inode {}", cur.ino)));
            }
            let dentry = self
                .ks
                .get_dentry(cur.ino, part)
                .ok_or_else(|| FsError::NotFound(part.to_string()))?;
            cur = self
                .ks
                .get_inode(dentry.child_ino)
                .ok_or_else(|| FsError::NotFound(part.to_string()))?;
        }
        Ok(cur)
    }
}

impl StateMachine for FsMetadataStateMachine {
    fn apply(&mut self, data: &[u8]) -> Vec<u8> {
        let resp = match serde_json::from_slice::<MetaCommand>(data) {
            Ok(cmd) => self.apply_command(cmd),
            Err(e) => MetaResponse::Err(FsError::Wire(format!(
                "invalid metadata command encoding: {e}"
            ))),
        };
        serde_json::to_vec(&resp).unwrap_or_default()
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&SNAP_MAGIC);
        out.push(SNAP_VERSION);
        out.extend_from_slice(&(self.ks.map.len() as u32).to_be_bytes());
        for (k, v) in &self.ks.map {
            out.extend_from_slice(&(k.len() as u32).to_be_bytes());
            out.extend_from_slice(k);
            out.extend_from_slice(&(v.len() as u32).to_be_bytes());
            out.extend_from_slice(v);
        }
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String> {
        if snapshot.len() < 11 {
            return Err("snapshot truncated".into());
        }
        if snapshot[0..2] != SNAP_MAGIC || snapshot[2] != SNAP_VERSION {
            return Err("invalid metadata snapshot magic/version".into());
        }
        let body_end = snapshot.len() - 4;
        let stored_crc = u32::from_be_bytes(
            snapshot[body_end..]
                .try_into()
                .map_err(|_| "bad crc slice")?,
        );
        if crc32fast::hash(&snapshot[..body_end]) != stored_crc {
            return Err("metadata snapshot CRC32 mismatch".into());
        }

        let count =
            u32::from_be_bytes(snapshot[3..7].try_into().map_err(|_| "bad count slice")?) as usize;
        let mut pos = 7usize;
        let mut map = BTreeMap::new();

        for _ in 0..count {
            let klen_bytes: [u8; 4] = snapshot
                .get(pos..pos + 4)
                .ok_or("truncated key length")?
                .try_into()
                .map_err(|_| "bad klen")?;
            let klen = u32::from_be_bytes(klen_bytes) as usize;
            pos += 4;

            let key = snapshot
                .get(pos..pos + klen)
                .ok_or("truncated key")?
                .to_vec();
            pos += klen;

            let vlen_bytes: [u8; 4] = snapshot
                .get(pos..pos + 4)
                .ok_or("truncated val length")?
                .try_into()
                .map_err(|_| "bad vlen")?;
            let vlen = u32::from_be_bytes(vlen_bytes) as usize;
            pos += 4;

            let val = snapshot
                .get(pos..pos + vlen)
                .ok_or("truncated val")?
                .to_vec();
            pos += vlen;

            map.insert(key, val);
        }

        if pos != body_end {
            return Err("trailing bytes in metadata snapshot".into());
        }

        self.ks.map = map;
        Ok(())
    }

    fn live_digests(&self) -> HashSet<BlobDigest> {
        self.ks
            .list_chunks()
            .into_iter()
            .filter(|(_, m)| m.refcount > 0 || m.state == ChunkState::Live)
            .map(|(d, _)| d)
            .collect()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
