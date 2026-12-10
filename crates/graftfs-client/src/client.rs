//! High-level async GraftFS client SDK with Builder configuration, parallel chunk writes,
//! hedged sub-block reads, CoW clones/snapshots, and cross-shard 2PC rename.

use crate::cache::MetadataCache;
use crate::transport::{ChunkTransport, MetadataTransport};
use bytes::Bytes;
use graft_multigroup::GroupId;
use graftfs_proto::{
    ChunkDigest, ChunkNodeId, ChunkNodeInfo, DEFAULT_CHUNK_SIZE, Dentry, Extent, ExtentWrite,
    FileKind, FsError, FsResult, INLINE_THRESHOLD, Inode, InodeId, MetaCommand, MetaReadRequest,
    MetaReadResponse, MetaResponse, MetaShardStats, ROOT_INODE, ReadMode, StorageCodec,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

/// Client configuration builder (Builder pattern).
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Desired chunk replication factor.
    pub replication_factor: usize,
    /// Fixed chunk stripe size in bytes.
    pub chunk_size: usize,
    /// Maximum concurrent chunk uploads/downloads per file operation.
    pub max_parallel_chunks: usize,
    /// Delay before issuing a hedged read to a secondary replica.
    pub hedge_delay: Duration,
    /// Metadata read consistency mode.
    pub read_mode: ReadMode,
    /// Metadata cache TTL (`Duration::ZERO` disables cache).
    pub cache_ttl: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            replication_factor: 3,
            chunk_size: DEFAULT_CHUNK_SIZE,
            max_parallel_chunks: 8,
            hedge_delay: Duration::from_millis(15),
            read_mode: ReadMode::Linearizable,
            cache_ttl: Duration::from_secs(2),
        }
    }
}

/// Fluent builder for [`GraftFsClient`].
#[derive(Debug, Clone, Default)]
pub struct ClientBuilder {
    config: ClientConfig,
}

impl ClientBuilder {
    /// Creates a new client builder with production defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the chunk replication factor.
    pub fn replication_factor(mut self, rf: usize) -> Self {
        self.config.replication_factor = rf.max(1);
        self
    }

    /// Sets the chunk stripe size in bytes.
    pub fn chunk_size(mut self, bytes: usize) -> Self {
        self.config.chunk_size = bytes.max(64 * 1024);
        self
    }

    /// Sets maximum concurrent chunk operations per request.
    pub fn max_parallel_chunks(mut self, limit: usize) -> Self {
        self.config.max_parallel_chunks = limit.max(1);
        self
    }

    /// Sets the hedged read delay threshold.
    pub fn hedge_delay(mut self, delay: Duration) -> Self {
        self.config.hedge_delay = delay;
        self
    }

    /// Sets the default metadata read consistency mode.
    pub fn read_mode(mut self, mode: ReadMode) -> Self {
        self.config.read_mode = mode;
        self
    }

    /// Sets metadata cache TTL (`Duration::ZERO` disables caching).
    pub fn cache_ttl(mut self, ttl: Duration) -> Self {
        self.config.cache_ttl = ttl;
        self
    }

    /// Builds a [`GraftFsClient`] from the configured options and transports.
    pub fn build<M: MetadataTransport, C: ChunkTransport>(
        self,
        meta: Arc<M>,
        chunk: Arc<C>,
    ) -> GraftFsClient<M, C> {
        GraftFsClient {
            cache: MetadataCache::new(self.config.cache_ttl),
            config: self.config,
            meta,
            chunk,
            txn_seq: AtomicU64::new(1),
        }
    }
}

/// Async GraftFS client SDK generic over metadata and chunk transports.
pub struct GraftFsClient<M: MetadataTransport, C: ChunkTransport> {
    config: ClientConfig,
    meta: Arc<M>,
    chunk: Arc<C>,
    cache: MetadataCache,
    txn_seq: AtomicU64,
}

impl<M: MetadataTransport + 'static, C: ChunkTransport + 'static> GraftFsClient<M, C> {
    /// Constructs a client with default configuration.
    pub fn new(meta: Arc<M>, chunk: Arc<C>) -> Self {
        ClientBuilder::new().build(meta, chunk)
    }

    fn now_ns() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }

    fn shard_key(ino: InodeId) -> [u8; 8] {
        ino.to_be_bytes()
    }

    async fn group_for_ino(&self, ino: InodeId) -> FsResult<GroupId> {
        self.meta.resolve_group(&Self::shard_key(ino)).await
    }

    async fn write_cmd(&self, group_id: GroupId, cmd: MetaCommand) -> FsResult<MetaResponse> {
        match self.meta.send_write(group_id, cmd).await? {
            MetaResponse::Err(e) => Err(e),
            ok => Ok(ok),
        }
    }

    async fn read_query(
        &self,
        group_id: GroupId,
        mode: ReadMode,
        req: MetaReadRequest,
    ) -> FsResult<MetaReadResponse> {
        match self.meta.send_read(group_id, mode, req).await? {
            MetaReadResponse::Err(e) => Err(e),
            ok => Ok(ok),
        }
    }

    fn split_path(path: &str) -> FsResult<(Vec<String>, String)> {
        let parts: Vec<String> = path
            .split('/')
            .filter(|p| !p.is_empty() && *p != ".")
            .map(ToString::to_string)
            .collect();
        let (last, rest) = parts
            .split_last()
            .ok_or_else(|| FsError::InvalidArgument("path cannot be root '/'".into()))?;
        Ok((rest.to_vec(), last.clone()))
    }

    async fn lookup_child(&self, parent: InodeId, name: &str) -> FsResult<Inode> {
        if self.config.read_mode == ReadMode::Linearizable
            && let Some(ino) = self.cache.get_dentry(parent, name)
            && let Some(cached_inode) = self.cache.get_inode(ino)
        {
            return Ok(cached_inode);
        }

        let gid = self.group_for_ino(parent).await?;
        let resp = self
            .read_query(
                gid,
                self.config.read_mode,
                MetaReadRequest::Lookup {
                    parent,
                    name: name.to_string(),
                },
            )
            .await?;

        match resp {
            MetaReadResponse::Inode(inode) => {
                self.cache.put_dentry(parent, name, inode.ino);
                self.cache.put_inode(&inode);
                Ok(inode)
            }
            other => Err(FsError::Internal(format!("unexpected lookup: {other:?}"))),
        }
    }

    async fn resolve_path(&self, path: &str) -> FsResult<Inode> {
        let parts: Vec<&str> = path
            .split('/')
            .filter(|p| !p.is_empty() && *p != ".")
            .collect();
        if parts.is_empty() {
            let gid = self.group_for_ino(ROOT_INODE).await?;
            return match self
                .read_query(
                    gid,
                    self.config.read_mode,
                    MetaReadRequest::Stat(ROOT_INODE),
                )
                .await?
            {
                MetaReadResponse::Inode(i) => Ok(i),
                other => Err(FsError::Internal(format!("unexpected stat: {other:?}"))),
            };
        }

        let mut cur = ROOT_INODE;
        let mut last_inode = None;
        for part in parts {
            let inode = self.lookup_child(cur, part).await?;
            cur = inode.ino;
            last_inode = Some(inode);
        }
        last_inode.ok_or_else(|| FsError::NotFound(path.to_string()))
    }

    async fn resolve_parent(&self, path: &str) -> FsResult<(InodeId, String)> {
        let (parents, leaf) = Self::split_path(path)?;
        let mut cur = ROOT_INODE;
        for p in parents {
            let inode = self.lookup_child(cur, &p).await?;
            if inode.kind != FileKind::Directory {
                return Err(FsError::NotADirectory(p));
            }
            cur = inode.ino;
        }
        Ok((cur, leaf))
    }

    /// Creates a directory at `path` (parent must exist).
    pub async fn mkdir(&self, path: &str) -> FsResult<Inode> {
        let (parent, name) = self.resolve_parent(path).await?;
        let gid = self.group_for_ino(parent).await?;
        match self
            .write_cmd(
                gid,
                MetaCommand::Mkdir {
                    parent,
                    name: name.clone(),
                    mode: 0o755,
                    now_ns: Self::now_ns(),
                },
            )
            .await?
        {
            MetaResponse::Inode(inode) => {
                self.cache.put_dentry(parent, &name, inode.ino);
                self.cache.put_inode(&inode);
                Ok(inode)
            }
            other => Err(FsError::Internal(format!("unexpected mkdir: {other:?}"))),
        }
    }

    /// Recursively creates directories along `path` (like `mkdir -p`).
    pub async fn mkdir_all(&self, path: &str) -> FsResult<Inode> {
        let mut cur = ROOT_INODE;
        let mut cur_inode = self.resolve_path("/").await?;
        for part in path.split('/').filter(|p| !p.is_empty() && *p != ".") {
            match self.lookup_child(cur, part).await {
                Ok(existing) => {
                    if existing.kind != FileKind::Directory {
                        return Err(FsError::NotADirectory(part.to_string()));
                    }
                    cur = existing.ino;
                    cur_inode = existing;
                }
                Err(FsError::NotFound(_)) => {
                    let gid = self.group_for_ino(cur).await?;
                    match self
                        .write_cmd(
                            gid,
                            MetaCommand::Mkdir {
                                parent: cur,
                                name: part.to_string(),
                                mode: 0o755,
                                now_ns: Self::now_ns(),
                            },
                        )
                        .await
                    {
                        Ok(MetaResponse::Inode(created)) => {
                            self.cache.put_dentry(cur, part, created.ino);
                            self.cache.put_inode(&created);
                            cur = created.ino;
                            cur_inode = created;
                        }
                        Err(FsError::AlreadyExists(_)) => {
                            let existing = self.lookup_child(cur, part).await?;
                            cur = existing.ino;
                            cur_inode = existing;
                        }
                        Err(e) => return Err(e),
                        Ok(other) => {
                            return Err(FsError::Internal(format!("unexpected mkdir: {other:?}")));
                        }
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(cur_inode)
    }

    /// Returns authoritative metadata attributes for `path`.
    pub async fn stat(&self, path: &str) -> FsResult<Inode> {
        self.cache.clear();
        self.resolve_path(path).await
    }

    /// Lists all directory entries at `path` (paginating automatically).
    pub async fn ls(&self, path: &str) -> FsResult<Vec<Dentry>> {
        let dir = self.resolve_path(path).await?;
        if dir.kind != FileKind::Directory {
            return Err(FsError::NotADirectory(path.to_string()));
        }
        let gid = self.group_for_ino(dir.ino).await?;
        let mut all = Vec::new();
        let mut cursor = None;
        loop {
            match self
                .read_query(
                    gid,
                    self.config.read_mode,
                    MetaReadRequest::ReadDir {
                        dir_ino: dir.ino,
                        cursor: cursor.clone(),
                        limit: 256,
                    },
                )
                .await?
            {
                MetaReadResponse::Entries { entries, has_more } => {
                    cursor = entries.last().map(|e| e.name.clone());
                    all.extend(entries);
                    if !has_more {
                        break;
                    }
                }
                other => return Err(FsError::Internal(format!("unexpected readdir: {other:?}"))),
            }
        }
        Ok(all)
    }

    /// Writes `data` to `path`, using inline storage for `<= 64 KiB` and parallel chunk fan-out above that.
    pub async fn write_file(&self, path: &str, data: &[u8]) -> FsResult<Inode> {
        self.cache.invalidate_extents(path);
        let (parent, name) = self.resolve_parent(path).await?;
        let gid = self.group_for_ino(parent).await?;

        if data.len() <= INLINE_THRESHOLD {
            match self
                .write_cmd(
                    gid,
                    MetaCommand::PutInline {
                        parent,
                        name: name.clone(),
                        data: data.to_vec(),
                        mode: 0o644,
                        now_ns: Self::now_ns(),
                    },
                )
                .await?
            {
                MetaResponse::Inode(inode) => {
                    self.cache.put_dentry(parent, &name, inode.ino);
                    self.cache.put_inode(&inode);
                    self.cache.invalidate_extents(path);
                    return Ok(inode);
                }
                other => {
                    return Err(FsError::Internal(format!(
                        "unexpected put_inline: {other:?}"
                    )));
                }
            }
        }

        // Ensure regular inode exists (create if missing) and capture current generation.
        let file_inode = match self.lookup_child(parent, &name).await {
            Ok(existing) => {
                if existing.kind == FileKind::Directory {
                    return Err(FsError::IsADirectory(path.to_string()));
                }
                existing
            }
            Err(FsError::NotFound(_)) => {
                match self
                    .write_cmd(
                        gid,
                        MetaCommand::CreateFile {
                            parent,
                            name: name.clone(),
                            mode: 0o644,
                            now_ns: Self::now_ns(),
                        },
                    )
                    .await
                {
                    Ok(MetaResponse::Inode(created)) => created,
                    Err(FsError::AlreadyExists(_)) => self.lookup_child(parent, &name).await?,
                    Err(e) => return Err(e),
                    Ok(other) => {
                        return Err(FsError::Internal(format!("unexpected create: {other:?}")));
                    }
                }
            }
            Err(e) => return Err(e),
        };

        let slices: Vec<(u64, Bytes)> = data
            .chunks(self.config.chunk_size)
            .enumerate()
            .map(|(i, c)| {
                (
                    (i * self.config.chunk_size) as u64,
                    Bytes::copy_from_slice(c),
                )
            })
            .collect();

        let placements = self
            .meta
            .allocate_placement(slices.len(), self.config.replication_factor)
            .await?;
        if placements.len() != slices.len() {
            return Err(FsError::Internal("placement count mismatch".into()));
        }

        let sem = Arc::new(Semaphore::new(self.config.max_parallel_chunks));
        let mut set = JoinSet::new();

        for (idx, ((offset, chunk_bytes), replicas)) in
            slices.into_iter().zip(placements.into_iter()).enumerate()
        {
            let permit = sem
                .clone()
                .acquire_owned()
                .await
                .map_err(|e| FsError::Internal(e.to_string()))?;
            let chunk_tx = self.chunk.clone();
            set.spawn(async move {
                let _guard = permit;
                let upload =
                    Self::upload_chunk_to_replicas(chunk_tx, replicas, chunk_bytes).await?;
                Ok::<(usize, u64, ExtentWrite), FsError>((idx, offset, upload))
            });
        }

        let mut uploaded: Vec<(usize, ExtentWrite)> = Vec::new();
        while let Some(res) = set.join_next().await {
            let (idx, _offset, ew) = res.map_err(|e| FsError::Internal(e.to_string()))??;
            uploaded.push((idx, ew));
        }
        uploaded.sort_by_key(|(idx, _)| *idx);
        let extents: Vec<ExtentWrite> = uploaded.into_iter().map(|(_, ew)| ew).collect();

        // Re-set file_offsets accurately (already set in upload_chunk_to_replicas? Set explicitly here).
        let mut final_extents = Vec::with_capacity(extents.len());
        let mut cur_offset = 0u64;
        for mut ew in extents {
            ew.extent.file_offset = cur_offset;
            cur_offset += ew.extent.len;
            final_extents.push(ew);
        }

        match self
            .write_cmd(
                gid,
                MetaCommand::CommitExtents {
                    ino: file_inode.ino,
                    expected_gen: Some(file_inode.generation),
                    new_size: data.len() as u64,
                    extents: final_extents,
                    replace_all: true,
                    now_ns: Self::now_ns(),
                },
            )
            .await?
        {
            MetaResponse::Inode(updated) => {
                self.cache.put_dentry(parent, &name, updated.ino);
                self.cache.put_inode(&updated);
                self.cache.invalidate_extents(path);
                Ok(updated)
            }
            other => Err(FsError::Internal(format!(
                "unexpected commit_extents: {other:?}"
            ))),
        }
    }

    async fn upload_chunk_to_replicas(
        chunk_tx: Arc<C>,
        replicas: Vec<ChunkNodeInfo>,
        chunk_bytes: Bytes,
    ) -> FsResult<ExtentWrite> {
        let raw_len = chunk_bytes.len() as u64;
        let mut rep_set = JoinSet::new();
        for node in replicas {
            let tx = chunk_tx.clone();
            let payload = chunk_bytes.clone();
            rep_set.spawn(async move {
                let (digest, _) = tx.put_chunk(node.node_id, node.addr, None, payload).await?;
                Ok::<(ChunkNodeId, ChunkDigest), FsError>((node.node_id, digest))
            });
        }

        let mut acked_nodes = Vec::new();
        let mut digest_opt = None;
        while let Some(res) = rep_set.join_next().await {
            if let Ok(Ok((nid, d))) = res {
                digest_opt = Some(d);
                acked_nodes.push(nid);
            }
        }

        let Some(digest) = digest_opt else {
            return Err(FsError::InsufficientReplicas(
                "0 chunk replicas accepted upload".into(),
            ));
        };
        if acked_nodes.is_empty() {
            return Err(FsError::InsufficientReplicas(
                "no replicas acknowledged chunk".into(),
            ));
        }

        Ok(ExtentWrite {
            extent: graftfs_proto::Extent {
                file_offset: 0,
                len: raw_len,
                chunk_digest: digest,
                chunk_offset: 0,
                codec: StorageCodec::Raw,
            },
            chunk_raw_size: raw_len as u32,
            replicas: acked_nodes,
        })
    }

    /// Reads the entire file contents at `path`.
    pub async fn read_file(&self, path: &str) -> FsResult<Vec<u8>> {
        self.read_range(path, 0, u64::MAX).await
    }

    /// Reads byte range `[offset, offset + len)` from `path` using hedged sub-block chunk reads.
    pub async fn read_range(&self, path: &str, offset: u64, len: u64) -> FsResult<Vec<u8>> {
        if path.split('/').all(|p| p.is_empty() || p == ".") {
            return Err(FsError::IsADirectory(path.to_string()));
        }

        let cache_enabled = !self.config.cache_ttl.is_zero();
        let (gid, meta_inode, extents, replica_map): (
            GroupId,
            Inode,
            Vec<Extent>,
            HashMap<ChunkDigest, Vec<ChunkNodeId>>,
        ) = if let Some(cached) = self.cache.get_file_extents(path) {
            cached
        } else {
            let (fetch_offset, fetch_len) = if cache_enabled {
                (0, u64::MAX)
            } else {
                (offset, len)
            };
            let root_gid = self.group_for_ino(ROOT_INODE).await?;
            let fast = self
                .read_query(
                    root_gid,
                    self.config.read_mode,
                    MetaReadRequest::ResolveAndGetExtents {
                        path: path.to_string(),
                        offset: fetch_offset,
                        len: fetch_len,
                    },
                )
                .await;

            let (gid, inode, extents, chunk_replicas) = match fast {
                Ok(MetaReadResponse::FileExtents {
                    inode,
                    extents,
                    chunk_replicas,
                }) => (root_gid, inode, extents, chunk_replicas),
                Ok(other) => {
                    return Err(FsError::Internal(format!(
                        "unexpected resolve_and_get_extents: {other:?}"
                    )));
                }
                Err(FsError::NotFound(_)) | Err(FsError::GroupNotFound(_)) => {
                    let (parent, name) = self.resolve_parent(path).await?;
                    let gid = self.group_for_ino(parent).await?;
                    let inode = self.lookup_child(parent, &name).await?;
                    if inode.kind == FileKind::Directory {
                        return Err(FsError::IsADirectory(path.to_string()));
                    }
                    match self
                        .read_query(
                            gid,
                            self.config.read_mode,
                            MetaReadRequest::GetExtents {
                                ino: inode.ino,
                                offset: fetch_offset,
                                len: fetch_len,
                            },
                        )
                        .await?
                    {
                        MetaReadResponse::FileExtents {
                            inode,
                            extents,
                            chunk_replicas,
                        } => (gid, inode, extents, chunk_replicas),
                        other => {
                            return Err(FsError::Internal(format!(
                                "unexpected get_extents: {other:?}"
                            )));
                        }
                    }
                }
                Err(e) => return Err(e),
            };

            if inode.kind == FileKind::Directory {
                return Err(FsError::IsADirectory(path.to_string()));
            }
            let replica_map: HashMap<ChunkDigest, Vec<ChunkNodeId>> =
                chunk_replicas.into_iter().collect();
            if cache_enabled {
                self.cache.put_file_extents(
                    path,
                    gid,
                    inode.clone(),
                    extents.clone(),
                    replica_map.clone(),
                );
            }
            (gid, inode, extents, replica_map)
        };

        if offset >= meta_inode.size || len == 0 {
            return Ok(Vec::new());
        }
        let wanted_end = offset.saturating_add(len).min(meta_inode.size);
        let total_len = (wanted_end - offset) as usize;

        if let Some(inline) = meta_inode.inline_data {
            let start = (offset as usize).min(inline.len());
            let end = (wanted_end as usize).min(inline.len());
            return Ok(inline[start..end].to_vec());
        }

        struct ReadSlice {
            out_start: usize,
            take_len: u64,
            digest: ChunkDigest,
            chunk_offset: u64,
            replicas: Option<Vec<ChunkNodeId>>,
        }

        let mut slices = Vec::new();
        for ext in extents {
            let ext_start = ext.file_offset;
            let ext_end = ext.file_offset.saturating_add(ext.len);
            let read_start = offset.max(ext_start);
            let read_end = wanted_end.min(ext_end);
            if read_end <= read_start {
                continue;
            }
            let take_len = read_end - read_start;
            let chunk_offset = ext.chunk_offset + (read_start - ext_start);
            let out_start = (read_start - offset) as usize;
            let replicas = replica_map.get(&ext.chunk_digest).cloned();
            slices.push(ReadSlice {
                out_start,
                take_len,
                digest: ext.chunk_digest,
                chunk_offset,
                replicas,
            });
        }

        let mut out = vec![0u8; total_len];
        if slices.len() == 1 {
            let slice = &slices[0];
            let chunk_bytes = Self::hedged_read_chunk_static(
                self.meta.clone(),
                self.chunk.clone(),
                self.config.read_mode,
                self.config.hedge_delay,
                gid,
                slice.digest,
                slice.chunk_offset,
                slice.take_len,
                slice.replicas.as_deref(),
            )
            .await?;
            if chunk_bytes.len() != slice.take_len as usize {
                return Err(FsError::CorruptData(format!(
                    "short chunk slice {} != expected {}",
                    chunk_bytes.len(),
                    slice.take_len
                )));
            }
            out[slice.out_start..slice.out_start + chunk_bytes.len()].copy_from_slice(&chunk_bytes);
            return Ok(out);
        }

        let sem = Arc::new(Semaphore::new(self.config.max_parallel_chunks));
        let mut set = JoinSet::new();
        for slice in slices {
            let permit = sem
                .clone()
                .acquire_owned()
                .await
                .map_err(|e| FsError::Internal(e.to_string()))?;
            let meta = self.meta.clone();
            let chunk = self.chunk.clone();
            let read_mode = self.config.read_mode;
            let hedge_delay = self.config.hedge_delay;
            set.spawn(async move {
                let _guard = permit;
                let chunk_bytes = Self::hedged_read_chunk_static(
                    meta,
                    chunk,
                    read_mode,
                    hedge_delay,
                    gid,
                    slice.digest,
                    slice.chunk_offset,
                    slice.take_len,
                    slice.replicas.as_deref(),
                )
                .await?;
                if chunk_bytes.len() != slice.take_len as usize {
                    return Err(FsError::CorruptData(format!(
                        "short chunk slice {} != expected {}",
                        chunk_bytes.len(),
                        slice.take_len
                    )));
                }
                Ok::<(usize, Bytes), FsError>((slice.out_start, chunk_bytes))
            });
        }

        while let Some(res) = set.join_next().await {
            let (out_start, chunk_bytes) = res.map_err(|e| FsError::Internal(e.to_string()))??;
            out[out_start..out_start + chunk_bytes.len()].copy_from_slice(&chunk_bytes);
        }

        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    async fn hedged_read_chunk_static(
        meta: Arc<M>,
        chunk: Arc<C>,
        read_mode: ReadMode,
        hedge_delay: Duration,
        group_id: GroupId,
        digest: ChunkDigest,
        offset: u64,
        len: u64,
        known_replicas: Option<&[ChunkNodeId]>,
    ) -> FsResult<Bytes> {
        let replicas = if let Some(reps) = known_replicas
            && !reps.is_empty()
        {
            reps.to_vec()
        } else {
            match meta
                .send_read(group_id, read_mode, MetaReadRequest::GetChunkMeta(digest))
                .await?
            {
                MetaReadResponse::ChunkMeta(cm) => cm.replicas,
                MetaReadResponse::Err(e) => return Err(e),
                other => {
                    return Err(FsError::Internal(format!(
                        "unexpected get_chunk_meta: {other:?}"
                    )));
                }
            }
        };

        let mut endpoints = Vec::with_capacity(replicas.len());
        for nid in replicas {
            if let Ok(Some(addr)) = meta.resolve_chunk_node(nid).await {
                endpoints.push((nid, addr));
            }
        }
        if endpoints.is_empty() {
            return Err(FsError::InsufficientReplicas(format!(
                "no reachable chunk replicas for {digest:?}"
            )));
        }

        // Fast hedged race between first two replicas if available.
        let (p_id, p_addr) = endpoints[0];
        let primary_fut = chunk.get_chunk(p_id, p_addr, digest, offset, Some(len));

        if endpoints.len() >= 2 && !hedge_delay.is_zero() {
            let (s_id, s_addr) = endpoints[1];
            tokio::pin!(primary_fut);
            tokio::select! {
                res = &mut primary_fut => {
                    if let Ok(bytes) = res {
                        return Ok(bytes);
                    }
                }
                _ = tokio::time::sleep(hedge_delay) => {
                    let secondary_fut = chunk.get_chunk(s_id, s_addr, digest, offset, Some(len));
                    tokio::pin!(secondary_fut);
                    tokio::select! {
                        r1 = &mut primary_fut => {
                            if let Ok(bytes) = r1 {
                                return Ok(bytes);
                            }
                            if let Ok(bytes) = secondary_fut.await {
                                return Ok(bytes);
                            }
                        }
                        r2 = &mut secondary_fut => {
                            if let Ok(bytes) = r2 {
                                return Ok(bytes);
                            }
                            if let Ok(bytes) = primary_fut.await {
                                return Ok(bytes);
                            }
                        }
                    }
                }
            }
        } else if let Ok(bytes) = primary_fut.await {
            return Ok(bytes);
        }

        // Sequential fallback across all remaining replicas.
        let mut last_err = FsError::InsufficientReplicas("all replicas failed".into());
        for &(nid, addr) in endpoints.iter().skip(1) {
            match chunk.get_chunk(nid, addr, digest, offset, Some(len)).await {
                Ok(bytes) => return Ok(bytes),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    /// Removes a regular file at `path`.
    pub async fn remove_file(&self, path: &str) -> FsResult<()> {
        let (parent, name) = self.resolve_parent(path).await?;
        let gid = self.group_for_ino(parent).await?;
        self.write_cmd(
            gid,
            MetaCommand::Unlink {
                parent,
                name: name.clone(),
                now_ns: Self::now_ns(),
            },
        )
        .await?;
        self.cache.invalidate_dentry(parent, &name);
        self.cache.invalidate_extents(path);
        Ok(())
    }

    /// Removes an empty directory at `path`.
    pub async fn remove_dir(&self, path: &str) -> FsResult<()> {
        let (parent, name) = self.resolve_parent(path).await?;
        let gid = self.group_for_ino(parent).await?;
        self.write_cmd(
            gid,
            MetaCommand::Rmdir {
                parent,
                name: name.clone(),
            },
        )
        .await?;
        self.cache.invalidate_dentry(parent, &name);
        self.cache.invalidate_extents(path);
        Ok(())
    }

    /// Renames `src_path` to `dst_path`, automatically upgrading to 2PC when spanning shards.
    pub async fn rename(&self, src_path: &str, dst_path: &str) -> FsResult<()> {
        self.meta.invalidate_shard_map();
        let (src_parent, src_name) = self.resolve_parent(src_path).await?;
        let (dst_parent, dst_name) = self.resolve_parent(dst_path).await?;
        let src_gid = self.group_for_ino(src_parent).await?;
        let dst_gid = self.group_for_ino(dst_parent).await?;

        self.cache.invalidate_dentry(src_parent, &src_name);
        self.cache.invalidate_dentry(dst_parent, &dst_name);
        self.cache.clear_extents();

        if src_gid == dst_gid {
            self.write_cmd(
                src_gid,
                MetaCommand::Rename {
                    src_parent,
                    src_name,
                    dst_parent,
                    dst_name,
                    now_ns: Self::now_ns(),
                },
            )
            .await?;
            return Ok(());
        }

        // Cross-shard 2PC rename.
        let txn_id =
            self.txn_seq.fetch_add(1, Ordering::Relaxed) ^ (Self::now_ns() & 0xFFFF_FFFF_0000_0000);
        let (inode, extents) = match self
            .write_cmd(
                src_gid,
                MetaCommand::PrepareCrossShardRename {
                    txn_id,
                    src_parent,
                    src_name,
                    dst_group: dst_gid,
                    dst_parent,
                    dst_name: dst_name.clone(),
                },
            )
            .await?
        {
            MetaResponse::PreparedRename { inode, extents } => (inode, extents),
            other => {
                return Err(FsError::Internal(format!(
                    "unexpected prepare_rename: {other:?}"
                )));
            }
        };

        if let Err(e) = self
            .write_cmd(
                dst_gid,
                MetaCommand::CommitCrossShardRenameTarget {
                    txn_id,
                    dst_parent,
                    dst_name,
                    inode,
                    extents,
                },
            )
            .await
        {
            let _ = self
                .write_cmd(src_gid, MetaCommand::AbortCrossShardRename { txn_id })
                .await;
            return Err(e);
        }

        self.write_cmd(
            src_gid,
            MetaCommand::FinalizeCrossShardRename {
                txn_id,
                now_ns: Self::now_ns(),
            },
        )
        .await?;
        Ok(())
    }

    /// Performs an $O(1)$ copy-on-write clone of `src_path` to `dst_path`.
    pub async fn cow_clone(&self, src_path: &str, dst_path: &str) -> FsResult<Inode> {
        let src = self.resolve_path(src_path).await?;
        let (dst_parent, dst_name) = self.resolve_parent(dst_path).await?;
        let gid = self.group_for_ino(dst_parent).await?;
        match self
            .write_cmd(
                gid,
                MetaCommand::CowClone {
                    src_ino: src.ino,
                    dst_parent,
                    dst_name: dst_name.clone(),
                    now_ns: Self::now_ns(),
                },
            )
            .await?
        {
            MetaResponse::Inode(inode) => {
                self.cache.put_dentry(dst_parent, &dst_name, inode.ino);
                self.cache.put_inode(&inode);
                self.cache.invalidate_extents(dst_path);
                Ok(inode)
            }
            other => Err(FsError::Internal(format!(
                "unexpected cow_clone: {other:?}"
            ))),
        }
    }

    /// Creates an $O(1)$ immutable CoW snapshot of directory `src_dir_path` at `dst_path`.
    pub async fn snapshot_dir(&self, src_dir_path: &str, dst_path: &str) -> FsResult<Inode> {
        let src = self.resolve_path(src_dir_path).await?;
        let (dst_parent, dst_name) = self.resolve_parent(dst_path).await?;
        let gid = self.group_for_ino(dst_parent).await?;
        match self
            .write_cmd(
                gid,
                MetaCommand::SnapshotDir {
                    src_dir_ino: src.ino,
                    dst_parent,
                    dst_name: dst_name.clone(),
                    now_ns: Self::now_ns(),
                },
            )
            .await?
        {
            MetaResponse::Inode(inode) => {
                self.cache.put_dentry(dst_parent, &dst_name, inode.ino);
                self.cache.put_inode(&inode);
                self.cache.invalidate_extents(dst_path);
                Ok(inode)
            }
            other => Err(FsError::Internal(format!(
                "unexpected snapshot_dir: {other:?}"
            ))),
        }
    }

    /// Fetches summary statistics for `group_id`.
    pub async fn stats(&self, group_id: GroupId) -> FsResult<MetaShardStats> {
        match self
            .read_query(group_id, self.config.read_mode, MetaReadRequest::Stats)
            .await?
        {
            MetaReadResponse::Stats(s) => Ok(s),
            other => Err(FsError::Internal(format!("unexpected stats: {other:?}"))),
        }
    }
}
