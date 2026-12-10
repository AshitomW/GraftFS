//! Self-verifying immutable chunk container format with 64 KiB sub-block CRC32 checksums.

use graft_blob::compute_sha256;
use graftfs_proto::{
    ChunkDigest, FsError, FsResult, StorageCodec, compress_adaptive, decompress_with_codec,
};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

const CONTAINER_MAGIC: [u8; 2] = *b"GC";
const CONTAINER_VERSION: u8 = 1;
const HEADER_LEN: usize = 64;
const INDEX_ENTRY_LEN: usize = 12; // offset: u32, len: u32, crc32: u32

#[derive(Debug, Clone, Copy)]
struct ContainerHeader {
    codec: StorageCodec,
    raw_len: u32,
    subblock_size: u32,
    block_count: u32,
    full_digest: ChunkDigest,
}

#[derive(Debug, Clone, Copy)]
struct SubBlockEntry {
    offset: u32,
    len: u32,
    crc32: u32,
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

fn read_header_and_index(
    file: &mut File,
    expected_digest: &ChunkDigest,
) -> FsResult<(ContainerHeader, Vec<SubBlockEntry>, u64)> {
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

    let mut entries = Vec::with_capacity(header.block_count as usize);
    for chunk in table_buf.chunks_exact(INDEX_ENTRY_LEN) {
        let offset = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        let len = u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        let crc32 = u32::from_be_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]);
        entries.push(SubBlockEntry { offset, len, crc32 });
    }

    let data_base = (HEADER_LEN + table_bytes_len) as u64;
    Ok((header, entries, data_base))
}

fn read_all_verified_blocks(
    file: &mut File,
    entries: &[SubBlockEntry],
    data_base: u64,
) -> FsResult<Vec<u8>> {
    let total_payload: usize = entries.iter().map(|e| e.len as usize).sum();
    let mut payload = Vec::with_capacity(total_payload);

    for (idx, entry) in entries.iter().enumerate() {
        file.seek(SeekFrom::Start(data_base + entry.offset as u64))?;
        let mut block = vec![0u8; entry.len as usize];
        file.read_exact(&mut block).map_err(|e| {
            FsError::CorruptData(format!("truncated sub-block {idx} in container: {e}"))
        })?;
        if crc32fast::hash(&block) != entry.crc32 {
            return Err(FsError::CorruptData(format!(
                "sub-block {idx} CRC32 mismatch"
            )));
        }
        payload.extend_from_slice(&block);
    }
    Ok(payload)
}

/// Reads and verifies the entire uncompressed chunk payload from `file`.
pub fn read_full_from_file(file: &mut File, expected_digest: &ChunkDigest) -> FsResult<Vec<u8>> {
    let (header, entries, data_base) = read_header_and_index(file, expected_digest)?;
    let payload = read_all_verified_blocks(file, &entries, data_base)?;
    let raw = decompress_with_codec(header.codec, &payload, header.raw_len as usize)?;
    if compute_sha256(&raw) != *expected_digest {
        return Err(FsError::CorruptData(
            "full chunk SHA-256 verification failed".into(),
        ));
    }
    Ok(raw)
}

/// Reads a byte range `[offset, offset + len)` reading only overlapping 64 KiB sub-blocks when `Raw`.
pub fn read_range_from_file(
    file: &mut File,
    expected_digest: &ChunkDigest,
    offset: u64,
    len: Option<u64>,
) -> FsResult<Vec<u8>> {
    let (header, entries, data_base) = read_header_and_index(file, expected_digest)?;
    let raw_len = header.raw_len as u64;
    if offset >= raw_len {
        return Ok(Vec::new());
    }
    let read_len = len.unwrap_or(raw_len - offset).min(raw_len - offset);
    if read_len == 0 {
        return Ok(Vec::new());
    }

    if header.codec != StorageCodec::Raw {
        let payload = read_all_verified_blocks(file, &entries, data_base)?;
        let full = decompress_with_codec(header.codec, &payload, header.raw_len as usize)?;
        let start = offset as usize;
        let end = start + read_len as usize;
        return Ok(full[start..end].to_vec());
    }

    let sb = header.subblock_size as u64;
    let first_block = (offset / sb) as usize;
    let last_block = ((offset + read_len - 1) / sb) as usize;

    let mut out = Vec::with_capacity(read_len as usize);
    for b_idx in first_block..=last_block {
        let entry = entries
            .get(b_idx)
            .ok_or_else(|| FsError::CorruptData(format!("missing sub-block index {b_idx}")))?;
        file.seek(SeekFrom::Start(data_base + entry.offset as u64))?;
        let mut block = vec![0u8; entry.len as usize];
        file.read_exact(&mut block)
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
        if let Some(part) = block.get(slice_start..slice_end) {
            out.extend_from_slice(part);
        }
    }
    Ok(out)
}

/// Validates full header, every sub-block CRC32, decompression, and SHA-256 digest for scrubbing.
pub fn verify_full_file(file: &mut File, expected_digest: &ChunkDigest) -> FsResult<u64> {
    let raw = read_full_from_file(file, expected_digest)?;
    Ok(raw.len() as u64)
}
