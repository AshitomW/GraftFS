#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use graftfs_proto::codec::{lz4_compress_block, lz4_decompress_block};
use graftfs_proto::{
    ChunkWireRequest, Frame, FrameHeader, FsError, MetaCommand, Opcode, StorageCodec, b64,
    compress_adaptive, decompress_with_codec, read_frame, write_frame,
};

#[tokio::test]
async fn test_binary_frame_roundtrip_and_crc_validation() {
    let req = ChunkWireRequest::Put {
        expected_digest: Some([0x42; 32]),
    };
    let payload = Bytes::from(vec![0xAB; 128 * 1024]);
    let frame = Frame::encode_typed(Opcode::ChunkPut, 777, &req, payload.clone()).unwrap();

    let mut buf = Vec::new();
    write_frame(&mut buf, &frame).await.unwrap();

    let mut cursor = std::io::Cursor::new(&buf);
    let decoded = read_frame(&mut cursor).await.unwrap();
    assert_eq!(decoded.header.opcode, Opcode::ChunkPut);
    assert_eq!(decoded.header.req_id, 777);
    assert_eq!(decoded.payload, payload);
    let decoded_req: ChunkWireRequest = decoded.decode_meta().unwrap();
    match decoded_req {
        ChunkWireRequest::Put { expected_digest } => assert_eq!(expected_digest, Some([0x42; 32])),
        other => panic!("unexpected req: {other:?}"),
    }

    // Corrupt a header byte -> must reject with Wire error.
    let mut bad_hdr: [u8; 24] = buf[0..24].try_into().unwrap();
    bad_hdr[12] ^= 0xFF;
    let err = FrameHeader::from_bytes(&bad_hdr).unwrap_err();
    assert!(matches!(err, FsError::Wire(_)));
}

#[test]
fn test_adaptive_lz4_compression_roundtrip_and_bounds_safety() {
    // Highly compressible payload -> selects Lz4.
    let repeating = vec![b'A'; 65_536];
    let (codec, encoded) = compress_adaptive(&repeating);
    assert_eq!(codec, StorageCodec::Lz4);
    assert!(encoded.len() < repeating.len() / 4);
    let decoded = decompress_with_codec(codec, &encoded, repeating.len()).unwrap();
    assert_eq!(decoded, repeating);

    // Pseudo-random incompressible payload -> selects Raw.
    let mut rng_buf = Vec::with_capacity(4096);
    let mut x = 0x1234_5678u32;
    for _ in 0..4096 {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        rng_buf.push((x >> 24) as u8);
    }
    let (codec2, encoded2) = compress_adaptive(&rng_buf);
    assert_eq!(codec2, StorageCodec::Raw);
    assert_eq!(
        decompress_with_codec(codec2, &encoded2, rng_buf.len()).unwrap(),
        rng_buf
    );

    // Mixed text-like repetitive pattern across boundary lengths.
    for size in [0usize, 1, 5, 16, 63, 64, 512, 13_337] {
        let data: Vec<u8> = (0..size).map(|i| ((i / 3) % 7) as u8).collect();
        let comp = lz4_compress_block(&data);
        let decomp = lz4_decompress_block(&comp, data.len()).unwrap();
        assert_eq!(decomp, data);
    }

    // Overlapping LZ4 match offsets (periods 1, 2, 3, 5, 7, 16) + mixed compressible/random tail.
    for period in [1usize, 2, 3, 5, 7, 16] {
        let mut pat = Vec::with_capacity(4096);
        for i in 0..4000 {
            pat.push(((i % period) as u8).wrapping_mul(37).wrapping_add(11));
        }
        pat.extend_from_slice(&rng_buf[..96]);
        let comp = lz4_compress_block(&pat);
        let decomp = lz4_decompress_block(&comp, pat.len()).unwrap();
        assert_eq!(decomp, pat, "mismatch for overlapping period {period}");
    }

    // Malformed compressed input must return CorruptData, never panic.
    let bad = vec![0xF0, 0xFF, 0xFF];
    assert!(matches!(
        lz4_decompress_block(&bad, 1024),
        Err(FsError::CorruptData(_))
    ));
}

#[test]
fn test_b64_and_meta_command_binary_codec_roundtrip() {
    for len in [0usize, 1, 2, 3, 4, 17, 1023] {
        let raw: Vec<u8> = (0..len).map(|i| ((i * 73 + 19) & 0xFF) as u8).collect();
        let encoded = b64::encode(&raw);
        let decoded = b64::decode(&encoded).unwrap();
        assert_eq!(decoded, raw);
    }

    let put = MetaCommand::PutInline {
        parent: 1,
        name: "hello.bin".into(),
        data: vec![0xFE; 4096],
        mode: 0o644,
        now_ns: 987_654_321,
    };
    let enc = put.encode_raft_bytes().unwrap();
    assert!(enc.len() < 4135, "expected compact binary PutInline");
    assert_eq!(MetaCommand::decode_raft_bytes(&enc).unwrap(), put);

    let mk = MetaCommand::Mkdir {
        parent: 1,
        name: "docs".into(),
        mode: 0o755,
        now_ns: 42,
    };
    let enc_mk = mk.encode_raft_bytes().unwrap();
    assert_eq!(MetaCommand::decode_raft_bytes(&enc_mk).unwrap(), mk);

    // Legacy raw JSON fallback still decodes seamlessly.
    let legacy = serde_json::to_vec(&mk).unwrap();
    assert_eq!(MetaCommand::decode_raft_bytes(&legacy).unwrap(), mk);
}
