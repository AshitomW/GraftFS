//! Reusable binary wire framing codec for metadata and chunk RPCs.
//!
//! Frame layout (24-byte big-endian header + metadata + raw binary payload):
//! - `0..2`: magic (`b"GF"`)
//! - `2`: version (`1u8`)
//! - `3`: opcode ([`Opcode`])
//! - `4..8`: CRC32 over the 24-byte header with bytes `4..8` zeroed
//! - `8..12`: `meta_len` (`u32`, `<= MAX_META_LEN`)
//! - `12..16`: `payload_len` (`u32`, `<= MAX_PAYLOAD_LEN`)
//! - `16..24`: `req_id` (`u64`)

use crate::error::{FsError, FsResult};
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io::IoSlice;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Fixed binary frame magic bytes.
pub const WIRE_MAGIC: [u8; 2] = *b"GF";

/// Current binary wire protocol version.
pub const WIRE_VERSION: u8 = 1;

/// Fixed size of [`FrameHeader`] in bytes.
pub const HEADER_SIZE: usize = 24;

/// Maximum permitted serialized metadata header length (4 MiB).
pub const MAX_META_LEN: usize = 4 * 1024 * 1024;

/// Maximum permitted raw binary payload length (32 MiB).
pub const MAX_PAYLOAD_LEN: usize = 32 * 1024 * 1024;

/// Wire operation discriminator stored in [`FrameHeader::opcode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Opcode {
    /// Metadata mutation RPC.
    MetaWrite = 1,
    /// Metadata read query RPC.
    MetaRead = 2,
    /// Metadata RPC response.
    MetaResp = 3,
    /// Chunk upload request.
    ChunkPut = 10,
    /// Chunk download request.
    ChunkGet = 11,
    /// Epoch-guarded chunk delete request.
    ChunkDelete = 12,
    /// Chunk presence probe.
    ChunkHas = 13,
    /// Chunk RPC response.
    ChunkResp = 14,
    /// Chunk-node health ping.
    HealthPing = 20,
}

impl TryFrom<u8> for Opcode {
    type Error = FsError;

    fn try_from(value: u8) -> FsResult<Self> {
        match value {
            1 => Ok(Self::MetaWrite),
            2 => Ok(Self::MetaRead),
            3 => Ok(Self::MetaResp),
            10 => Ok(Self::ChunkPut),
            11 => Ok(Self::ChunkGet),
            12 => Ok(Self::ChunkDelete),
            13 => Ok(Self::ChunkHas),
            14 => Ok(Self::ChunkResp),
            20 => Ok(Self::HealthPing),
            other => Err(FsError::Wire(format!("unknown wire opcode: {other}"))),
        }
    }
}

/// 24-byte CRC32-protected binary frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    /// Wire operation code.
    pub opcode: Opcode,
    /// Byte length of the serialized metadata section.
    pub meta_len: u32,
    /// Byte length of the raw binary payload section.
    pub payload_len: u32,
    /// Correlation request identifier.
    pub req_id: u64,
}

impl FrameHeader {
    /// Encodes the header into 24 big-endian bytes with an embedded CRC32 checksum.
    pub fn to_bytes(&self) -> [u8; HEADER_SIZE] {
        let mut buf = [0u8; HEADER_SIZE];
        buf[0..2].copy_from_slice(&WIRE_MAGIC);
        buf[2] = WIRE_VERSION;
        buf[3] = self.opcode as u8;
        // bytes 4..8 reserved for CRC32 (zeroed while hashing)
        buf[8..12].copy_from_slice(&self.meta_len.to_be_bytes());
        buf[12..16].copy_from_slice(&self.payload_len.to_be_bytes());
        buf[16..24].copy_from_slice(&self.req_id.to_be_bytes());
        let crc = crc32fast::hash(&buf);
        buf[4..8].copy_from_slice(&crc.to_be_bytes());
        buf
    }

    /// Decodes and validates a 24-byte header, rejecting magic/version/CRC/bounds errors.
    pub fn from_bytes(buf: &[u8; HEADER_SIZE]) -> FsResult<Self> {
        if buf[0..2] != WIRE_MAGIC {
            return Err(FsError::Wire("invalid wire frame magic".into()));
        }
        if buf[2] != WIRE_VERSION {
            return Err(FsError::Wire(format!(
                "unsupported wire version: {}",
                buf[2]
            )));
        }

        let stored_crc = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let mut check = *buf;
        check[4..8].copy_from_slice(&[0u8; 4]);
        let computed_crc = crc32fast::hash(&check);
        if stored_crc != computed_crc {
            return Err(FsError::Wire("wire header CRC32 mismatch".into()));
        }

        let opcode = Opcode::try_from(buf[3])?;
        let meta_len = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let payload_len = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
        let req_id = u64::from_be_bytes([
            buf[16], buf[17], buf[18], buf[19], buf[20], buf[21], buf[22], buf[23],
        ]);

        if (meta_len as usize) > MAX_META_LEN {
            return Err(FsError::Wire(format!(
                "meta_len {meta_len} exceeds max {MAX_META_LEN}"
            )));
        }
        if (payload_len as usize) > MAX_PAYLOAD_LEN {
            return Err(FsError::Wire(format!(
                "payload_len {payload_len} exceeds max {MAX_PAYLOAD_LEN}"
            )));
        }

        Ok(Self {
            opcode,
            meta_len,
            payload_len,
            req_id,
        })
    }
}

/// Decoded binary RPC frame separating control metadata from zero-overhead binary payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Validated 24-byte frame header.
    pub header: FrameHeader,
    /// Serialized metadata section.
    pub meta: Vec<u8>,
    /// Raw binary payload bytes.
    pub payload: Bytes,
}

impl Frame {
    /// Builds a [`Frame`] from a typed metadata header and raw binary payload.
    pub fn encode_typed<M: Serialize>(
        opcode: Opcode,
        req_id: u64,
        meta: &M,
        payload: Bytes,
    ) -> FsResult<Self> {
        let meta_bytes = serde_json::to_vec(meta).map_err(|e| FsError::Wire(e.to_string()))?;
        if meta_bytes.len() > MAX_META_LEN {
            return Err(FsError::Wire(format!(
                "encoded meta length {} exceeds max {MAX_META_LEN}",
                meta_bytes.len()
            )));
        }
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err(FsError::Wire(format!(
                "payload length {} exceeds max {MAX_PAYLOAD_LEN}",
                payload.len()
            )));
        }
        Ok(Self {
            header: FrameHeader {
                opcode,
                meta_len: meta_bytes.len() as u32,
                payload_len: payload.len() as u32,
                req_id,
            },
            meta: meta_bytes,
            payload,
        })
    }

    /// Deserializes the metadata section into `M`.
    pub fn decode_meta<M: DeserializeOwned>(&self) -> FsResult<M> {
        serde_json::from_slice(&self.meta).map_err(|e| FsError::Wire(e.to_string()))
    }
}

/// Writes a [`Frame`] to an async stream using vectored I/O (`writev`) and flushes.
pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, frame: &Frame) -> FsResult<()> {
    let hdr = frame.header.to_bytes();
    let parts: [&[u8]; 3] = [&hdr, &frame.meta, &frame.payload];
    let mut part_idx = 0usize;
    let mut part_off = 0usize;
    let mut iov = [IoSlice::new(&[]), IoSlice::new(&[]), IoSlice::new(&[])];

    while part_idx < parts.len() {
        let mut iov_len = 0usize;
        for (j, slice) in parts.iter().enumerate().skip(part_idx) {
            let s = if j == part_idx {
                &slice[part_off..]
            } else {
                slice
            };
            if !s.is_empty() {
                iov[iov_len] = IoSlice::new(s);
                iov_len += 1;
            }
        }
        if iov_len == 0 {
            break;
        }
        let n = writer.write_vectored(&iov[..iov_len]).await?;
        if n == 0 {
            return Err(FsError::Io("unexpected EOF during vectored write".into()));
        }
        let mut adv = n;
        while adv > 0 && part_idx < parts.len() {
            let rem = parts[part_idx].len() - part_off;
            if adv < rem {
                part_off += adv;
                adv = 0;
            } else {
                adv -= rem;
                part_idx += 1;
                part_off = 0;
            }
        }
    }
    writer.flush().await?;
    Ok(())
}

/// Reads and validates a [`Frame`] from an async stream.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> FsResult<Frame> {
    let mut hdr_buf = [0u8; HEADER_SIZE];
    reader.read_exact(&mut hdr_buf).await?;
    let header = FrameHeader::from_bytes(&hdr_buf)?;

    let mut meta = vec![0u8; header.meta_len as usize];
    if !meta.is_empty() {
        reader.read_exact(&mut meta).await?;
    }

    let mut payload_vec = vec![0u8; header.payload_len as usize];
    if !payload_vec.is_empty() {
        reader.read_exact(&mut payload_vec).await?;
    }

    Ok(Frame {
        header,
        meta,
        payload: Bytes::from(payload_vec),
    })
}
