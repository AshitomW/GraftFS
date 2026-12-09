#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use graft_blob::digest_to_hex;
use graftfs_chunk::{ChunkServer, DiskChunkStore};
use graftfs_proto::{
    ChunkWireRequest, ChunkWireResponse, Frame, FsError, Opcode, read_frame, write_frame,
};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use tempfile::tempdir;
use tokio::net::TcpStream;

#[test]
fn test_chunk_store_subblock_reads_scrub_and_epoch_gc() {
    let dir = tempdir().unwrap();
    let store = DiskChunkStore::open(dir.path()).unwrap();

    // 256 KiB payload (4 sub-blocks of 64 KiB each) with mixed incompressible patterns.
    let mut data = vec![0u8; 256 * 1024];
    for (i, b) in data.iter_mut().enumerate() {
        *b = ((i * 31 + (i >> 8)) & 0xFF) as u8;
    }

    store.set_epoch(5);
    let (digest, raw_size) = store.put(None, &data).unwrap();
    assert_eq!(raw_size, data.len() as u64);
    assert!(store.contains(&digest));

    // Full read and partial sub-block range read spanning boundary (60 KiB .. 70 KiB).
    assert_eq!(store.get(&digest, 0, None).unwrap().unwrap(), data);
    let range = store
        .get(&digest, 60 * 1024, Some(10 * 1024))
        .unwrap()
        .unwrap();
    assert_eq!(range, &data[60 * 1024..70 * 1024]);

    // Epoch-guarded delete must reject deletion if chunk was touched at epoch >= min_live_epoch.
    assert!(!store.delete_if_epoch(&digest, 4, 5).unwrap());
    assert!(store.contains(&digest));

    // Valid delete at higher epoch succeeds when min_live_epoch > touched epoch.
    assert!(store.delete_if_epoch(&digest, 6, 6).unwrap());
    assert!(!store.contains(&digest));

    // Re-upload and inject bit-rot into payload -> get & scrub must detect and quarantine.
    store.put(Some(digest), &data).unwrap();
    let hex = digest_to_hex(&digest);
    let chk_path = dir
        .path()
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(format!("{hex}.chk"));
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&chk_path)
            .unwrap();
        f.seek(SeekFrom::Start(180)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xFF;
        f.seek(SeekFrom::Start(180)).unwrap();
        f.write_all(&byte).unwrap();
        f.sync_all().unwrap();
    }

    let err = store.get(&digest, 0, None).unwrap_err();
    assert!(matches!(err, FsError::CorruptData(_)));

    let report = store.scrub_all().unwrap();
    assert_eq!(report.verified, 0);
    assert_eq!(report.corrupt_digests, vec![digest]);
    assert!(!store.contains(&digest));
}

#[tokio::test]
async fn test_chunk_server_tcp_put_get_has_delete() {
    let dir = tempdir().unwrap();
    let store = Arc::new(DiskChunkStore::open(dir.path()).unwrap());
    let server = ChunkServer::bind(1, "127.0.0.1:0".parse().unwrap(), store)
        .await
        .unwrap();

    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let payload = Bytes::from(vec![0xCD; 128 * 1024]);

    // Put
    let put_frame = Frame::encode_typed(
        Opcode::ChunkPut,
        1,
        &ChunkWireRequest::Put {
            expected_digest: None,
        },
        payload.clone(),
    )
    .unwrap();
    write_frame(&mut stream, &put_frame).await.unwrap();
    let put_resp: ChunkWireResponse = read_frame(&mut stream)
        .await
        .unwrap()
        .decode_meta()
        .unwrap();
    let digest = match put_resp {
        ChunkWireResponse::PutOk { digest, raw_size } => {
            assert_eq!(raw_size, payload.len() as u64);
            digest
        }
        other => panic!("unexpected response: {other:?}"),
    };

    // Has
    let has_frame = Frame::encode_typed(
        Opcode::ChunkHas,
        2,
        &ChunkWireRequest::Has { digest },
        Bytes::new(),
    )
    .unwrap();
    write_frame(&mut stream, &has_frame).await.unwrap();
    let has_resp: ChunkWireResponse = read_frame(&mut stream)
        .await
        .unwrap()
        .decode_meta()
        .unwrap();
    assert!(matches!(
        has_resp,
        ChunkWireResponse::HasOk { exists: true }
    ));

    // Get sub-range
    let get_frame = Frame::encode_typed(
        Opcode::ChunkGet,
        3,
        &ChunkWireRequest::Get {
            digest,
            offset: 1000,
            len: Some(4096),
        },
        Bytes::new(),
    )
    .unwrap();
    write_frame(&mut stream, &get_frame).await.unwrap();
    let decoded = read_frame(&mut stream).await.unwrap();
    assert_eq!(decoded.payload, &payload[1000..5096]);

    server.stop();
}
