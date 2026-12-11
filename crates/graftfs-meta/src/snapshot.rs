//! Compact binary CRC32-protected snapshot encoder/decoder for [`MetaKeySpace`].

use crate::keyspace::MetaKeySpace;
use graftfs_proto::{
    ChunkDigest, ChunkMeta, ChunkState, CrossShardTxnPhase, CrossShardTxnState, Dentry, Extent,
    FileKind, Inode, StorageCodec,
};
use std::collections::BTreeMap;

const SNAP_MAGIC: [u8; 2] = *b"GM";
const SNAP_VERSION: u8 = 2;

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| "snapshot offset overflow".to_string())?;
        let s = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| "snapshot truncated".to_string())?;
        self.pos = end;
        Ok(s)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, String> {
        let b: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| "bad u32".to_string())?;
        Ok(u32::from_le_bytes(b))
    }

    fn u64(&mut self) -> Result<u64, String> {
        let b: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| "bad u64".to_string())?;
        Ok(u64::from_le_bytes(b))
    }

    fn opt_u64(&mut self) -> Result<Option<u64>, String> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => Err("bad opt_u64 tag".to_string()),
        }
    }

    fn string(&mut self) -> Result<String, String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map(ToString::to_string)
            .map_err(|e| format!("bad utf8: {e}"))
    }

    fn opt_bytes(&mut self) -> Result<Option<Vec<u8>>, String> {
        match self.u8()? {
            0 => Ok(None),
            1 => {
                let len = self.u32()? as usize;
                Ok(Some(self.take(len)?.to_vec()))
            }
            _ => Err("bad opt_bytes tag".to_string()),
        }
    }

    fn digest(&mut self) -> Result<ChunkDigest, String> {
        self.take(32)?
            .try_into()
            .map_err(|_| "bad digest".to_string())
    }
}

fn encode_kind(kind: FileKind) -> u8 {
    match kind {
        FileKind::Regular => 0,
        FileKind::Directory => 1,
        FileKind::Symlink => 2,
    }
}

fn decode_kind(tag: u8) -> Result<FileKind, String> {
    match tag {
        0 => Ok(FileKind::Regular),
        1 => Ok(FileKind::Directory),
        2 => Ok(FileKind::Symlink),
        _ => Err(format!("invalid FileKind tag: {tag}")),
    }
}

fn push_opt_u64(out: &mut Vec<u8>, v: Option<u64>) {
    match v {
        Some(n) => {
            out.push(1);
            out.extend_from_slice(&n.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn push_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

pub(crate) fn encode_snapshot(ks: &MetaKeySpace) -> Vec<u8> {
    let dentry_total: usize = ks.dentries.values().map(BTreeMap::len).sum();
    let extent_total: usize = ks.extents.values().map(BTreeMap::len).sum();
    let est = 64
        + ks.inodes.len() * 64
        + dentry_total * 32
        + extent_total * 60
        + ks.chunks.len() * 64
        + ks.txns.len() * 80;
    let mut out = Vec::with_capacity(est);

    out.extend_from_slice(&SNAP_MAGIC);
    out.push(SNAP_VERSION);
    out.extend_from_slice(&ks.next_ino.to_le_bytes());
    out.extend_from_slice(&ks.gc_epoch.to_le_bytes());

    out.extend_from_slice(&(ks.inodes.len() as u32).to_le_bytes());
    for inode in ks.inodes.values() {
        out.extend_from_slice(&inode.ino.to_le_bytes());
        out.push(encode_kind(inode.kind));
        out.extend_from_slice(&inode.mode.to_le_bytes());
        out.extend_from_slice(&inode.size.to_le_bytes());
        out.extend_from_slice(&inode.generation.to_le_bytes());
        out.extend_from_slice(&inode.nlink.to_le_bytes());
        out.extend_from_slice(&inode.ctime_ns.to_le_bytes());
        out.extend_from_slice(&inode.mtime_ns.to_le_bytes());
        out.push(u8::from(inode.immutable_snap));
        match &inode.inline_data {
            Some(bytes) => {
                out.push(1);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            None => out.push(0),
        }
    }

    out.extend_from_slice(&(dentry_total as u32).to_le_bytes());
    for dir in ks.dentries.values() {
        for d in dir.values() {
            out.extend_from_slice(&d.parent_ino.to_le_bytes());
            push_str(&mut out, &d.name);
            out.extend_from_slice(&d.child_ino.to_le_bytes());
            out.push(encode_kind(d.kind));
        }
    }

    out.extend_from_slice(&(extent_total as u32).to_le_bytes());
    for (&ino, exts) in &ks.extents {
        for ext in exts.values() {
            out.extend_from_slice(&ino.to_le_bytes());
            out.extend_from_slice(&ext.file_offset.to_le_bytes());
            out.extend_from_slice(&ext.len.to_le_bytes());
            out.extend_from_slice(&ext.chunk_digest);
            out.extend_from_slice(&ext.chunk_offset.to_le_bytes());
            out.push(ext.codec as u8);
        }
    }

    out.extend_from_slice(&(ks.chunks.len() as u32).to_le_bytes());
    for (digest, cm) in &ks.chunks {
        out.extend_from_slice(digest);
        out.extend_from_slice(&cm.raw_size.to_le_bytes());
        out.extend_from_slice(&cm.refcount.to_le_bytes());
        out.push(match cm.state {
            ChunkState::Live => 0,
            ChunkState::Quarantined => 1,
        });
        push_opt_u64(&mut out, cm.quarantined_epoch);
        push_opt_u64(&mut out, cm.quarantined_at_ns);
        out.extend_from_slice(&(cm.replicas.len() as u32).to_le_bytes());
        for &r in &cm.replicas {
            out.extend_from_slice(&r.to_le_bytes());
        }
    }

    out.extend_from_slice(&(ks.txns.len() as u32).to_le_bytes());
    for txn in ks.txns.values() {
        out.extend_from_slice(&txn.txn_id.to_le_bytes());
        out.extend_from_slice(&txn.src_parent.to_le_bytes());
        push_str(&mut out, &txn.src_name);
        out.extend_from_slice(&txn.child_ino.to_le_bytes());
        out.push(encode_kind(txn.kind));
        out.extend_from_slice(&txn.dst_group.to_le_bytes());
        out.extend_from_slice(&txn.dst_parent.to_le_bytes());
        push_str(&mut out, &txn.dst_name);
        out.push(match txn.phase {
            CrossShardTxnPhase::Prepared => 0,
            CrossShardTxnPhase::TargetCommitted => 1,
            CrossShardTxnPhase::Finalized => 2,
            CrossShardTxnPhase::Aborted => 3,
        });
    }

    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

pub(crate) fn decode_snapshot(snapshot: &[u8]) -> Result<MetaKeySpace, String> {
    if snapshot.len() < 23 {
        return Err("snapshot truncated".into());
    }
    if snapshot[0..2] != SNAP_MAGIC || snapshot[2] != SNAP_VERSION {
        return Err("invalid metadata snapshot magic/version".into());
    }
    let body_end = snapshot.len() - 4;
    let stored_crc = u32::from_le_bytes(
        snapshot[body_end..]
            .try_into()
            .map_err(|_| "bad crc slice".to_string())?,
    );
    if crc32fast::hash(&snapshot[..body_end]) != stored_crc {
        return Err("metadata snapshot CRC32 mismatch".into());
    }

    let mut r = Reader::new(&snapshot[3..body_end]);
    let mut ks = MetaKeySpace::new();
    ks.next_ino = r.u64()?;
    ks.gc_epoch = r.u64()?;

    let inode_count = r.u32()? as usize;
    for _ in 0..inode_count {
        let ino = r.u64()?;
        let kind = decode_kind(r.u8()?)?;
        let mode = r.u32()?;
        let size = r.u64()?;
        let generation = r.u64()?;
        let nlink = r.u32()?;
        let ctime_ns = r.u64()?;
        let mtime_ns = r.u64()?;
        let immutable_snap = r.u8()? != 0;
        let inline_data = r.opt_bytes()?;
        ks.inodes.insert(
            ino,
            Inode {
                ino,
                kind,
                mode,
                size,
                generation,
                nlink,
                ctime_ns,
                mtime_ns,
                inline_data,
                immutable_snap,
            },
        );
    }

    let dentry_count = r.u32()? as usize;
    for _ in 0..dentry_count {
        let parent_ino = r.u64()?;
        let name = r.string()?;
        let child_ino = r.u64()?;
        let kind = decode_kind(r.u8()?)?;
        ks.dentries.entry(parent_ino).or_default().insert(
            name.clone(),
            Dentry {
                parent_ino,
                name,
                child_ino,
                kind,
            },
        );
    }

    let extent_count = r.u32()? as usize;
    for _ in 0..extent_count {
        let ino = r.u64()?;
        let file_offset = r.u64()?;
        let len = r.u64()?;
        let chunk_digest = r.digest()?;
        let chunk_offset = r.u64()?;
        let codec = StorageCodec::try_from(r.u8()?).map_err(|e| e.to_string())?;
        ks.extents.entry(ino).or_default().insert(
            file_offset,
            Extent {
                file_offset,
                len,
                chunk_digest,
                chunk_offset,
                codec,
            },
        );
    }

    let chunk_count = r.u32()? as usize;
    for _ in 0..chunk_count {
        let digest = r.digest()?;
        let raw_size = r.u32()?;
        let refcount = r.u64()?;
        let state = match r.u8()? {
            0 => ChunkState::Live,
            1 => ChunkState::Quarantined,
            other => return Err(format!("invalid ChunkState tag: {other}")),
        };
        let quarantined_epoch = r.opt_u64()?;
        let quarantined_at_ns = r.opt_u64()?;
        let rep_len = r.u32()? as usize;
        let mut replicas = Vec::with_capacity(rep_len.min(64));
        for _ in 0..rep_len {
            replicas.push(r.u64()?);
        }
        ks.chunks.insert(
            digest,
            ChunkMeta {
                raw_size,
                refcount,
                replicas,
                state,
                quarantined_epoch,
                quarantined_at_ns,
            },
        );
    }

    let txn_count = r.u32()? as usize;
    for _ in 0..txn_count {
        let txn_id = r.u64()?;
        let src_parent = r.u64()?;
        let src_name = r.string()?;
        let child_ino = r.u64()?;
        let kind = decode_kind(r.u8()?)?;
        let dst_group = r.u64()?;
        let dst_parent = r.u64()?;
        let dst_name = r.string()?;
        let phase = match r.u8()? {
            0 => CrossShardTxnPhase::Prepared,
            1 => CrossShardTxnPhase::TargetCommitted,
            2 => CrossShardTxnPhase::Finalized,
            3 => CrossShardTxnPhase::Aborted,
            other => return Err(format!("invalid CrossShardTxnPhase tag: {other}")),
        };
        ks.txns.insert(
            txn_id,
            CrossShardTxnState {
                txn_id,
                src_parent,
                src_name,
                child_ino,
                kind,
                dst_group,
                dst_parent,
                dst_name,
                phase,
            },
        );
    }

    if r.pos != r.buf.len() {
        return Err("trailing bytes in metadata snapshot".into());
    }
    Ok(ks)
}
