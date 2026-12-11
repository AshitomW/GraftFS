//! Self-verifying immutable chunk container format with 64 KiB sub-block CRC32 checksums.

use graft_blob::compute_sha256;
use graftfs_proto::{
    ChunkDigest, FsError, FsResult, StorageCodec, compress_adaptive, decompress_with_codec,
};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::FileExt;

const CONTAINER_MAGIC: [u8; 2] = *b"GC";
const CONTAINER_VERSION: u8 = 1;
const HEADER_LEN: usize = 64;
const INDEX_ENTRY_LEN: usize = 12; // offset: u32, len: u32, crc32: u32

/// Parsed immutable header and sub-block index for a chunk container.
#[derive(Debug, Clone)]
pub struct ParsedContainerMeta {
    pub(crate) header: ContainerHeader,
    pub(crate) entries: Vec<SubBlockEntry>,
    pub(crate) data_base: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ContainerHeader {
    pub(crate) codec: StorageCodec,
    pub(crate) raw_len: u32,
    pub(crate) subblock_size: u32,
    pub(crate) block_count: u32,
    pub(crate) full_digest: ChunkDigest,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SubBlockEntry {
    pub(crate) offset: u32,
    pub(crate) len: u32,
    pub(crate) crc32: u32,
}

impl ContainerHeader {
    fn to_bytes(self) -> [u8; HEADER_LEN] {
        let mut buf = [0u8; HEADER_LEN];
        buf[0..2].copy_from_slice(&CONTAINER_MAGIC);
        buf[2] = CONTAINER_VERSION;
        buf[3] = self.codec as u8;
        buf[4..8].copy_from_slice(&self.raw_len.to_be_bytes());
        buf[8..12].copy_from_slice(&self.subblock_size.to_be_bytes());
        buf[12..16].copy_from_slice(&self.block_count.to_be_bytes());
        buf[16..48].copy_from_slice(&self.full_digest);
        // bytes 48..52 reserved for header CRC32
        let crc = crc32fast::hash(&buf);
        buf[48..52].copy_from_slice(&crc.to_be_bytes());
        buf
    }

    fn from_bytes(buf: &[u8; HEADER_LEN]) -> FsResult<Self> {
        if buf[0..2] != CONTAINER_MAGIC {
            return Err(FsError::CorruptData("invalid chunk container magic".into()));
        }
        if buf[2] != CONTAINER_VERSION {
            return Err(FsError::CorruptData(format!(
                "unsupported chunk container version: {}",
                buf[2]
            )));
        }

        let stored_crc = u32::from_be_bytes([buf[48], buf[49], buf[50], buf[51]]);
        let mut check = *buf;
        check[48..52].copy_from_slice(&[0u8; 4]);
        if crc32fast::hash(&check) != stored_crc {
            return Err(FsError::CorruptData(
                "chunk container header CRC32 mismatch".into(),
            ));
        }

        let codec = StorageCodec::try_from(buf[3])?;
        let raw_len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let subblock_size = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let block_count = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
        let mut full_digest = [0u8; 32];
        full_digest.copy_from_slice(&buf[16..48]);

        if subblock_size == 0 {
            return Err(FsError::CorruptData("zero subblock_size in header".into()));
        }

        Ok(Self {
            codec,
            raw_len,
            subblock_size,
            block_count,
            full_digest,
        })
    }
}

/// Encodes raw chunk bytes into a self-verifying container, returning `(digest, container_bytes)`.
pub fn encode_chunk(raw_data: &[u8], subblock_size: usize) -> FsResult<(ChunkDigest, Vec<u8>)> {
    let full_digest = compute_sha256(raw_data);
    let bytes = encode_chunk_with_digest(raw_data, subblock_size, full_digest)?;
    Ok((full_digest, bytes))
}

/// Encodes raw chunk bytes into a self-verifying container using a precomputed SHA-256 digest.
pub fn encode_chunk_with_digest(
    raw_data: &[u8],
    subblock_size: usize,
    full_digest: ChunkDigest,
) -> FsResult<Vec<u8>> {
    let raw_len = u32::try_from(raw_data.len())
        .map_err(|_| FsError::InvalidArgument("chunk exceeds u32 length".into()))?;
    let sb_size = subblock_size.max(1024);
    let (codec, payload) = compress_adaptive(raw_data);

    let block_count = if payload.is_empty() {
        0u32
    } else {
        payload.len().div_ceil(sb_size) as u32
    };

    let header = ContainerHeader {
        codec,
        raw_len,
        subblock_size: sb_size as u32,
        block_count,
        full_digest,
    };

    let table_len = (block_count as usize) * INDEX_ENTRY_LEN;
    let mut out = Vec::with_capacity(HEADER_LEN + table_len + payload.len());
    out.extend_from_slice(&header.to_bytes());

    let mut offset = 0u32;
    for chunk in payload.chunks(sb_size) {
        let len = chunk.len() as u32;
        let crc = crc32fast::hash(chunk);
        out.extend_from_slice(&offset.to_be_bytes());
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&crc.to_be_bytes());
        offset = offset.saturating_add(len);
    }

    out.extend_from_slice(&payload);
    Ok(out)
}

fn decode_index_table(table_buf: &[u8], block_count: usize) -> Vec<SubBlockEntry> {
    let mut entries = Vec::with_capacity(block_count);
    for chunk in table_buf.chunks_exact(INDEX_ENTRY_LEN) {
        let offset = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        let len = u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        let crc32 = u32::from_be_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]);
        entries.push(SubBlockEntry { offset, len, crc32 });
    }
    entries
}

/// Parses and validates a chunk container header and sub-block index from an open file.
pub fn parse_container_meta(
    file: &mut File,
    expected_digest: &ChunkDigest,
) -> FsResult<ParsedContainerMeta> {
    file.seek(SeekFrom::Start(0))?;
    let mut hdr_buf = [0u8; HEADER_LEN];
    file.read_exact(&mut hdr_buf)
        .map_err(|e| FsError::CorruptData(format!("truncated chunk header: {e}")))?;
    let header = ContainerHeader::from_bytes(&hdr_buf)?;
    if header.full_digest != *expected_digest {
        return Err(FsError::CorruptData(
            "chunk container digest does not match filename".into(),
        ));
    }

    let table_bytes_len = (header.block_count as usize)
        .checked_mul(INDEX_ENTRY_LEN)
        .ok_or_else(|| FsError::CorruptData("block table size overflow".into()))?;
    let mut table_buf = vec![0u8; table_bytes_len];
    if !table_buf.is_empty() {
        file.read_exact(&mut table_buf)
            .map_err(|e| FsError::CorruptData(format!("truncated sub-block index: {e}")))?;
    }

    let entries = decode_index_table(&table_buf, header.block_count as usize);
    let data_base = (HEADER_LEN + table_bytes_len) as u64;
    Ok(ParsedContainerMeta {
        header,
        entries,
        data_base,
    })
}

/// Parses container metadata directly from an in-memory container byte slice (zero disk I/O).
pub fn parse_container_meta_from_bytes(
    bytes: &[u8],
    expected_digest: &ChunkDigest,
) -> FsResult<ParsedContainerMeta> {
    let hdr_slice = bytes
        .get(..HEADER_LEN)
        .ok_or_else(|| FsError::CorruptData("truncated in-memory container header".into()))?;
    let hdr_buf: [u8; HEADER_LEN] = hdr_slice
        .try_into()
        .map_err(|_| FsError::CorruptData("bad header slice".into()))?;
    let header = ContainerHeader::from_bytes(&hdr_buf)?;
    if header.full_digest != *expected_digest {
        return Err(FsError::CorruptData("container digest mismatch".into()));
    }
    let table_bytes_len = (header.block_count as usize)
        .checked_mul(INDEX_ENTRY_LEN)
        .ok_or_else(|| FsError::CorruptData("block table size overflow".into()))?;
    let table_end = HEADER_LEN + table_bytes_len;
    let table_buf = bytes
        .get(HEADER_LEN..table_end)
        .ok_or_else(|| FsError::CorruptData("truncated container index".into()))?;
    let entries = decode_index_table(table_buf, header.block_count as usize);
    Ok(ParsedContainerMeta {
        header,
        entries,
        data_base: table_end as u64,
    })
}

fn read_exact_at_pos(file: &mut File, pos: u64, buf: &mut [u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        file.read_exact_at(buf, pos)
    }
    #[cfg(not(unix))]
    {
        file.seek(SeekFrom::Start(pos))?;
        file.read_exact(buf)
    }
}

fn read_all_verified_blocks(
    file: &mut File,
    entries: &[SubBlockEntry],
    data_base: u64,
) -> FsResult<Vec<u8>> {
    let total_payload: usize = entries.iter().map(|e| e.len as usize).sum();
    let mut payload = vec![0u8; total_payload];
    if !payload.is_empty() {
        read_exact_at_pos(file, data_base, &mut payload)
            .map_err(|e| FsError::CorruptData(format!("truncated chunk container payload: {e}")))?;
    }

    for (idx, entry) in entries.iter().enumerate() {
        let start = entry.offset as usize;
        let end = start
            .checked_add(entry.len as usize)
            .ok_or_else(|| FsError::CorruptData(format!("sub-block {idx} offset overflow")))?;
        let slice = payload
            .get(start..end)
            .ok_or_else(|| FsError::CorruptData(format!("sub-block {idx} out of bounds")))?;
        if crc32fast::hash(slice) != entry.crc32 {
            return Err(FsError::CorruptData(format!(
                "sub-block {idx} CRC32 mismatch"
            )));
        }
    }
    Ok(payload)
}

/// Reads and verifies the entire uncompressed chunk payload from `file`.
pub fn read_full_from_file(file: &mut File, expected_digest: &ChunkDigest) -> FsResult<Vec<u8>> {
    let meta = parse_container_meta(file, expected_digest)?;
    let payload = read_all_verified_blocks(file, &meta.entries, meta.data_base)?;
    if meta.header.codec == StorageCodec::Raw {
        if payload.len() != meta.header.raw_len as usize {
            return Err(FsError::CorruptData(format!(
                "raw payload length {} != expected {}",
                payload.len(),
                meta.header.raw_len
            )));
        }
        if compute_sha256(&payload) != *expected_digest {
            return Err(FsError::CorruptData(
                "full chunk SHA-256 verification failed".into(),
            ));
        }
        return Ok(payload);
    }

    let raw = decompress_with_codec(meta.header.codec, &payload, meta.header.raw_len as usize)?;
    if compute_sha256(&raw) != *expected_digest {
        return Err(FsError::CorruptData(
            "full chunk SHA-256 verification failed".into(),
        ));
    }
    Ok(raw)
}

/// Reads a verified sub-block range using cached container metadata (zero header seek on cache hit).
pub fn read_range_with_meta(
    file: &mut File,
    meta: &ParsedContainerMeta,
    offset: u64,
    len: Option<u64>,
) -> FsResult<Vec<u8>> {
    let raw_len = meta.header.raw_len as u64;
    if offset >= raw_len {
        return Ok(Vec::new());
    }
    let read_len = len.unwrap_or(raw_len - offset).min(raw_len - offset);
    if read_len == 0 {
        return Ok(Vec::new());
    }

    if meta.header.codec != StorageCodec::Raw {
        let payload = read_all_verified_blocks(file, &meta.entries, meta.data_base)?;
        let full =
            decompress_with_codec(meta.header.codec, &payload, meta.header.raw_len as usize)?;
        let start = offset as usize;
        let end = start + read_len as usize;
        return Ok(full[start..end].to_vec());
    }

    let sb = meta.header.subblock_size as u64;
    let first_block = (offset / sb) as usize;
    let last_block = ((offset + read_len - 1) / sb) as usize;

    let mut out = if first_block == last_block {
        Vec::new()
    } else {
        Vec::with_capacity(read_len as usize)
    };

    for b_idx in first_block..=last_block {
        let entry = meta
            .entries
            .get(b_idx)
            .ok_or_else(|| FsError::CorruptData(format!("missing sub-block index {b_idx}")))?;
        let mut block = vec![0u8; entry.len as usize];
        read_exact_at_pos(file, meta.data_base + entry.offset as u64, &mut block)
            .map_err(|e| FsError::CorruptData(format!("truncated sub-block {b_idx}: {e}")))?;
        if crc32fast::hash(&block) != entry.crc32 {
            return Err(FsError::CorruptData(format!(
                "sub-block {b_idx} CRC32 mismatch"
            )));
        }

        let block_start_in_file = (b_idx as u64) * sb;
        let slice_start = offset.saturating_sub(block_start_in_file) as usize;
        let block_end_in_file = block_start_in_file + block.len() as u64;
        let wanted_end = (offset + read_len).min(block_end_in_file);
        let slice_end = (wanted_end - block_start_in_file) as usize;
        if first_block == last_block && slice_start == 0 && slice_end == block.len() {
            return Ok(block);
        }
        if let Some(part) = block.get(slice_start..slice_end) {
            out.extend_from_slice(part);
        }
    }
    Ok(out)
}

/// Reads a byte range `[offset, offset + len)` reading only overlapping 64 KiB sub-blocks when `Raw`.
pub fn read_range_from_file(
    file: &mut File,
    expected_digest: &ChunkDigest,
    offset: u64,
    len: Option<u64>,
) -> FsResult<Vec<u8>> {
    let meta = parse_container_meta(file, expected_digest)?;
    read_range_with_meta(file, &meta, offset, len)
}

/// Validates full header, every sub-block CRC32, decompression, and SHA-256 digest for scrubbing.
pub fn verify_full_file(file: &mut File, expected_digest: &ChunkDigest) -> FsResult<u64> {
    let raw = read_full_from_file(file, expected_digest)?;
    Ok(raw.len() as u64)
}
