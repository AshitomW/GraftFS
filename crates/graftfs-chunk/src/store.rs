//! Sharded disk-backed chunk store with atomic writes, epoch-guarded GC, and bit-rot scrubbing.

use crate::container::{
    ParsedContainerMeta, encode_chunk_with_digest, parse_container_meta,
    parse_container_meta_from_bytes, read_full_from_file, read_range_with_meta, verify_full_file,
};
use bytes::Bytes;
use graft_blob::{compute_sha256, digest_to_hex, hex_to_digest};
use graftfs_proto::{ChunkDigest, DEFAULT_SUBBLOCK_SIZE, FsError, FsResult};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const MAX_META_CACHE: usize = 4096;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Summary produced by [`DiskChunkStore::scrub_all`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScrubReport {
    /// Number of valid chunks verified end-to-end.
    pub verified: usize,
    /// Digests whose on-disk containers failed integrity checks and were quarantined.
    pub corrupt_digests: Vec<ChunkDigest>,
}

/// Disk-backed content-addressed chunk store (`<root>/<hex[0..2]>/<hex[2..4]>/<hex>.chk`).
pub struct DiskChunkStore {
    root: PathBuf,
    quarantine_dir: PathBuf,
    current_epoch: AtomicU64,
    touch_epochs: Mutex<HashMap<ChunkDigest, u64>>,
    meta_cache: Mutex<HashMap<ChunkDigest, Arc<ParsedContainerMeta>>>,
    capacity_bytes: u64,
    used_bytes: AtomicU64,
}

impl DiskChunkStore {
    /// Opens or initializes a chunk store directory at `root`.
    pub fn open<P: AsRef<Path>>(root: P) -> FsResult<Self> {
        Self::open_with_capacity(root, 100 * 1024 * 1024 * 1024)
    }

    /// Opens or initializes a chunk store directory with a configured virtual capacity limit.
    pub fn open_with_capacity<P: AsRef<Path>>(root: P, capacity_bytes: u64) -> FsResult<Self> {
        let root_buf = root.as_ref().to_path_buf();
        let quarantine_dir = root_buf.join("quarantine");
        fs::create_dir_all(&root_buf)?;
        fs::create_dir_all(&quarantine_dir)?;
        let initial_used: u64 = scan_chunk_paths(&root_buf, &quarantine_dir)
            .into_iter()
            .filter_map(|(_, p)| fs::metadata(p).ok().map(|m| m.len()))
            .sum();
        Ok(Self {
            root: root_buf,
            quarantine_dir,
            current_epoch: AtomicU64::new(1),
            touch_epochs: Mutex::new(HashMap::new()),
            meta_cache: Mutex::new(HashMap::new()),
            capacity_bytes,
            used_bytes: AtomicU64::new(initial_used),
        })
    }

    fn cache_meta(&self, digest: ChunkDigest, meta: Arc<ParsedContainerMeta>) {
        let mut cache = self.meta_cache.lock();
        if cache.len() >= MAX_META_CACHE {
            cache.clear();
        }
        cache.insert(digest, meta);
    }

    /// Updates the store's observed cluster GC epoch.
    pub fn set_epoch(&self, epoch: u64) {
        self.current_epoch.fetch_max(epoch, Ordering::Relaxed);
    }

    /// Returns the store's root directory.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Estimates available free bytes against configured capacity in O(1) time.
    pub fn free_bytes(&self) -> u64 {
        self.capacity_bytes
            .saturating_sub(self.used_bytes.load(Ordering::Relaxed))
    }

    fn sub_used_bytes(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let _ = self
            .used_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(bytes))
            });
    }

    fn chunk_path(&self, digest: &ChunkDigest) -> PathBuf {
        let hex = digest_to_hex(digest);
        self.root
            .join(&hex[0..2])
            .join(&hex[2..4])
            .join(format!("{hex}.chk"))
    }

    /// Atomically verifies, encodes, and persists `data` as a sub-block verified chunk container.
    pub fn put(
        &self,
        expected_digest: Option<ChunkDigest>,
        data: &[u8],
    ) -> FsResult<(ChunkDigest, u64)> {
        let computed = compute_sha256(data);
        if let Some(exp) = expected_digest
            && exp != computed
        {
            return Err(FsError::CorruptData(
                "uploaded chunk SHA-256 mismatch".into(),
            ));
        }

        let epoch = self.current_epoch.load(Ordering::Relaxed);
        let final_path = self.chunk_path(&computed);
        if final_path.exists() {
            self.touch_epochs.lock().insert(computed, epoch);
            return Ok((computed, data.len() as u64));
        }

        let container_bytes = encode_chunk_with_digest(data, DEFAULT_SUBBLOCK_SIZE, computed)?;
        let container_len = container_bytes.len() as u64;
        if container_len > self.free_bytes() {
            return Err(FsError::NoSpace("chunk store capacity exceeded".into()));
        }

        let parent = final_path
            .parent()
            .ok_or_else(|| FsError::Io("invalid chunk parent path".into()))?;
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".tmp.{}.{seq}", std::process::id()));

        let open_tmp = |path: &Path| {
            OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(path)
        };
        let mut file = match open_tmp(&tmp_path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                fs::create_dir_all(parent)?;
                open_tmp(&tmp_path)?
            }
            Err(e) => return Err(e.into()),
        };

        file.write_all(&container_bytes)?;
        file.sync_data()?;
        drop(file);

        fs::rename(&tmp_path, &final_path)?;
        self.used_bytes.fetch_add(container_len, Ordering::Relaxed);
        if let Ok(meta) = parse_container_meta_from_bytes(&container_bytes, &computed) {
            self.cache_meta(computed, Arc::new(meta));
        }
        if let Ok(dir_handle) = File::open(parent) {
            let _ = dir_handle.sync_all();
        }
        self.touch_epochs.lock().insert(computed, epoch);
        Ok((computed, data.len() as u64))
    }

    /// Reads and verifies either the full chunk or the requested byte range `[offset, offset + len)`.
    pub fn get(
        &self,
        digest: &ChunkDigest,
        offset: u64,
        len: Option<u64>,
    ) -> FsResult<Option<Bytes>> {
        let path = self.chunk_path(digest);
        let mut file = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        let bytes = if offset == 0 && len.is_none() {
            read_full_from_file(&mut file, digest)?
        } else {
            let cached = self.meta_cache.lock().get(digest).cloned();
            let meta = match cached {
                Some(m) => m,
                None => {
                    let parsed = Arc::new(parse_container_meta(&mut file, digest)?);
                    self.cache_meta(*digest, parsed.clone());
                    parsed
                }
            };
            read_range_with_meta(&mut file, &meta, offset, len)?
        };
        Ok(Some(Bytes::from(bytes)))
    }

    /// Returns `true` if the chunk exists on disk.
    pub fn contains(&self, digest: &ChunkDigest) -> bool {
        self.chunk_path(digest).exists()
    }

    /// Deletes a chunk only if it has not been touched/revived at or above `min_live_epoch`.
    pub fn delete_if_epoch(
        &self,
        digest: &ChunkDigest,
        delete_epoch: u64,
        min_live_epoch: u64,
    ) -> FsResult<bool> {
        self.set_epoch(delete_epoch.saturating_add(1));

        let mut touches = self.touch_epochs.lock();
        if let Some(&touched) = touches.get(digest)
            && touched >= min_live_epoch
        {
            return Ok(false);
        }

        let path = self.chunk_path(digest);
        if !path.exists() {
            touches.remove(digest);
            return Ok(false);
        }
        let removed_len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        fs::remove_file(path)?;
        self.sub_used_bytes(removed_len);
        self.meta_cache.lock().remove(digest);
        touches.remove(digest);
        Ok(true)
    }

    /// Lists all chunk digests currently stored on disk.
    pub fn list_digests(&self) -> FsResult<Vec<ChunkDigest>> {
        Ok(self
            .list_chunk_paths()
            .into_iter()
            .map(|(d, _)| d)
            .collect())
    }

    /// Scans every chunk on disk, validating full sub-block CRCs and SHA-256 digests,
    /// moving any corrupt containers into `<root>/quarantine`.
    pub fn scrub_all(&self) -> FsResult<ScrubReport> {
        let mut report = ScrubReport::default();
        for (digest, path) in self.list_chunk_paths() {
            let ok = match File::open(&path) {
                Ok(mut f) => verify_full_file(&mut f, &digest).is_ok(),
                Err(_) => false,
            };
            if ok {
                report.verified += 1;
            } else {
                let removed_len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                let quarantine_path = self
                    .quarantine_dir
                    .join(format!("{}.corrupt", digest_to_hex(&digest)));
                if fs::rename(&path, quarantine_path).is_ok() {
                    self.sub_used_bytes(removed_len);
                }
                self.meta_cache.lock().remove(&digest);
                report.corrupt_digests.push(digest);
            }
        }
        Ok(report)
    }

    fn list_chunk_paths(&self) -> Vec<(ChunkDigest, PathBuf)> {
        scan_chunk_paths(&self.root, &self.quarantine_dir)
    }
}

fn scan_chunk_paths(root: &Path, quarantine_dir: &Path) -> Vec<(ChunkDigest, PathBuf)> {
    let mut results = Vec::new();
    let Ok(l1_entries) = fs::read_dir(root) else {
        return results;
    };
    for l1 in l1_entries.flatten() {
        let p1 = l1.path();
        if !p1.is_dir() || p1 == quarantine_dir {
            continue;
        }
        let Ok(l2_entries) = fs::read_dir(&p1) else {
            continue;
        };
        for l2 in l2_entries.flatten() {
            let p2 = l2.path();
            if !p2.is_dir() {
                continue;
            }
            let Ok(files) = fs::read_dir(&p2) else {
                continue;
            };
            for entry in files.flatten() {
                let fname = entry.file_name();
                let s = fname.to_string_lossy();
                if let Some(hex) = s.strip_suffix(".chk")
                    && let Some(digest) = hex_to_digest(hex)
                {
                    results.push((digest, entry.path()));
                }
            }
        }
    }
    results
}
