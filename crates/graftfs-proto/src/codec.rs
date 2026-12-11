//! Adaptive storage compression codecs (Strategy pattern) with bounds-checked pure-Rust LZ4.

use crate::error::{FsError, FsResult};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Compression codec applied to a chunk container payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum StorageCodec {
    /// Uncompressed raw bytes.
    Raw = 0,
    /// Pure-Rust LZ4 block compression.
    Lz4 = 1,
}

impl TryFrom<u8> for StorageCodec {
    type Error = FsError;

    fn try_from(value: u8) -> FsResult<Self> {
        match value {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Lz4),
            other => Err(FsError::CorruptData(format!(
                "unknown storage codec tag: {other}"
            ))),
        }
    }
}

/// Adaptively compresses `raw`, choosing `Lz4` only when it saves at least 15% space.
///
/// Uses zero-copy `Cow::Borrowed(raw)` whenever compression is skipped, and samples the
/// first 4 KiB on buffers >= 16 KiB to avoid burning CPU on incompressible data.
pub fn compress_adaptive(raw: &[u8]) -> (StorageCodec, Cow<'_, [u8]>) {
    if raw.len() < 64 {
        return (StorageCodec::Raw, Cow::Borrowed(raw));
    }
    if raw.len() >= 16_384 {
        let sample = &raw[..4096];
        let sample_comp = lz4_compress_block(sample);
        if sample_comp.len().saturating_mul(100) >= sample.len().saturating_mul(90) {
            return (StorageCodec::Raw, Cow::Borrowed(raw));
        }
    }
    let compressed = lz4_compress_block(raw);
    if compressed.len().saturating_mul(100) < raw.len().saturating_mul(85) {
        (StorageCodec::Lz4, Cow::Owned(compressed))
    } else {
        (StorageCodec::Raw, Cow::Borrowed(raw))
    }
}

/// Decompresses `data` according to `codec` and verifies exact `expected_raw_len`.
pub fn decompress_with_codec(
    codec: StorageCodec,
    data: &[u8],
    expected_raw_len: usize,
) -> FsResult<Vec<u8>> {
    match codec {
        StorageCodec::Raw => {
            if data.len() != expected_raw_len {
                return Err(FsError::CorruptData(format!(
                    "raw payload length {} != expected {expected_raw_len}",
                    data.len()
                )));
            }
            Ok(data.to_vec())
        }
        StorageCodec::Lz4 => lz4_decompress_block(data, expected_raw_len),
    }
}

const HASH_LOG: usize = 12;
const HASH_SIZE: usize = 1 << HASH_LOG;
const MIN_MATCH: usize = 4;
const LAST_LITERALS: usize = 5;

fn read_u32_le(src: &[u8], idx: usize) -> Option<u32> {
    let slice = src.get(idx..idx.checked_add(4)?)?;
    let arr: [u8; 4] = slice.try_into().ok()?;
    Some(u32::from_le_bytes(arr))
}

fn lz4_hash(val: u32) -> usize {
    ((val.wrapping_mul(2_654_435_761)) >> (32 - HASH_LOG)) as usize & (HASH_SIZE - 1)
}

fn push_extended_len(out: &mut Vec<u8>, mut extra: usize) {
    while extra >= 255 {
        out.push(255);
        extra -= 255;
    }
    out.push(extra as u8);
}

/// Compresses `src` into a standard LZ4 block (zero `unsafe`, zero panics).
pub fn lz4_compress_block(src: &[u8]) -> Vec<u8> {
    if src.is_empty() {
        return Vec::new();
    }
    if src.len() < MIN_MATCH + LAST_LITERALS {
        let mut out = Vec::with_capacity(src.len() + 1 + src.len() / 255);
        let lit_len = src.len();
        if lit_len >= 15 {
            out.push(0xF0);
            push_extended_len(&mut out, lit_len - 15);
        } else {
            out.push((lit_len as u8) << 4);
        }
        out.extend_from_slice(src);
        return out;
    }

    let mut out = Vec::with_capacity(src.len() / 2 + 16);
    let mut table = [u32::MAX; HASH_SIZE];
    let mut anchor = 0usize;
    let mut pos = 0usize;
    let mut search_match_nb = 1usize << 6;
    let match_limit = src.len().saturating_sub(LAST_LITERALS);

    while pos + MIN_MATCH <= match_limit {
        let Some(cur_u32) = read_u32_le(src, pos) else {
            break;
        };
        let h = lz4_hash(cur_u32);
        let candidate = table[h] as usize;
        table[h] = pos as u32;

        let valid_match = candidate < pos
            && pos - candidate <= 65_535
            && read_u32_le(src, candidate) == Some(cur_u32);

        if !valid_match {
            let step = search_match_nb >> 6;
            search_match_nb += 1;
            pos += step;
            continue;
        }
        search_match_nb = 1usize << 6;

        // Word-at-a-time match extension while respecting `match_limit`.
        let mut match_len = MIN_MATCH;
        while pos + match_len + 8 <= match_limit {
            let (Some(a), Some(b)) = (
                src.get(candidate + match_len..candidate + match_len + 8),
                src.get(pos + match_len..pos + match_len + 8),
            ) else {
                break;
            };
            let (Ok(aa), Ok(bb)) = (<[u8; 8]>::try_from(a), <[u8; 8]>::try_from(b)) else {
                break;
            };
            let diff = u64::from_le_bytes(aa) ^ u64::from_le_bytes(bb);
            if diff == 0 {
                match_len += 8;
            } else {
                match_len += (diff.trailing_zeros() >> 3) as usize;
                break;
            }
        }
        while pos + match_len < match_limit
            && src.get(candidate + match_len) == src.get(pos + match_len)
        {
            match_len += 1;
        }

        let lit_len = pos - anchor;
        let enc_match = match_len - MIN_MATCH;
        let lit_nibble = lit_len.min(15) as u8;
        let match_nibble = enc_match.min(15) as u8;
        out.push((lit_nibble << 4) | match_nibble);

        if lit_len >= 15 {
            push_extended_len(&mut out, lit_len - 15);
        }
        if let Some(lits) = src.get(anchor..pos) {
            out.extend_from_slice(lits);
        }

        let offset = (pos - candidate) as u16;
        out.extend_from_slice(&offset.to_le_bytes());

        if enc_match >= 15 {
            push_extended_len(&mut out, enc_match - 15);
        }

        pos += match_len;
        anchor = pos;
    }

    // Emit remaining tail literals.
    let tail_len = src.len().saturating_sub(anchor);
    if tail_len >= 15 {
        out.push(0xF0);
        push_extended_len(&mut out, tail_len - 15);
    } else {
        out.push((tail_len as u8) << 4);
    }
    if let Some(tail) = src.get(anchor..) {
        out.extend_from_slice(tail);
    }
    out
}

/// Decompresses an LZ4 block verifying exact `expected_raw_len` with strict bounds checks.
pub fn lz4_decompress_block(src: &[u8], expected_raw_len: usize) -> FsResult<Vec<u8>> {
    if expected_raw_len == 0 {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        return Err(FsError::CorruptData(
            "non-empty compressed block for zero-length payload".into(),
        ));
    }

    let mut out = Vec::with_capacity(expected_raw_len);
    let mut pos = 0usize;

    while pos < src.len() {
        let token = *src
            .get(pos)
            .ok_or_else(|| FsError::CorruptData("truncated LZ4 token".into()))?;
        pos += 1;

        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                let extra = *src
                    .get(pos)
                    .ok_or_else(|| FsError::CorruptData("truncated LZ4 literal length".into()))?;
                pos += 1;
                lit_len = lit_len
                    .checked_add(extra as usize)
                    .ok_or_else(|| FsError::CorruptData("LZ4 literal length overflow".into()))?;
                if extra != 255 {
                    break;
                }
            }
        }

        let lit_end = pos
            .checked_add(lit_len)
            .ok_or_else(|| FsError::CorruptData("LZ4 literal end overflow".into()))?;
        let lits = src
            .get(pos..lit_end)
            .ok_or_else(|| FsError::CorruptData("truncated LZ4 literals".into()))?;
        if out.len() + lits.len() > expected_raw_len {
            return Err(FsError::CorruptData(
                "LZ4 literals exceed expected output size".into(),
            ));
        }
        out.extend_from_slice(lits);
        pos = lit_end;

        if pos >= src.len() {
            break;
        }

        let off_bytes = src
            .get(pos..pos + 2)
            .ok_or_else(|| FsError::CorruptData("truncated LZ4 match offset".into()))?;
        let offset = u16::from_le_bytes([off_bytes[0], off_bytes[1]]) as usize;
        pos += 2;

        if offset == 0 || offset > out.len() {
            return Err(FsError::CorruptData(format!(
                "invalid LZ4 match offset {offset} at out_len {}",
                out.len()
            )));
        }

        let mut match_len = ((token & 0x0F) as usize) + MIN_MATCH;
        if (token & 0x0F) == 15 {
            loop {
                let extra = *src
                    .get(pos)
                    .ok_or_else(|| FsError::CorruptData("truncated LZ4 match length".into()))?;
                pos += 1;
                match_len = match_len
                    .checked_add(extra as usize)
                    .ok_or_else(|| FsError::CorruptData("LZ4 match length overflow".into()))?;
                if extra != 255 {
                    break;
                }
            }
        }

        if out.len() + match_len > expected_raw_len {
            return Err(FsError::CorruptData(
                "LZ4 match exceeds expected output size".into(),
            ));
        }

        let match_start = out.len() - offset;
        if offset >= match_len {
            out.extend_from_within(match_start..match_start + match_len);
        } else {
            let mut remaining = match_len;
            let mut step = offset;
            while remaining > 0 {
                let take = step.min(remaining);
                let start = out.len() - step;
                out.extend_from_within(start..start + take);
                remaining -= take;
                step = step.saturating_mul(2);
            }
        }
    }

    if out.len() != expected_raw_len {
        return Err(FsError::CorruptData(format!(
            "decompressed size {} != expected {expected_raw_len}",
            out.len()
        )));
    }
    Ok(out)
}
