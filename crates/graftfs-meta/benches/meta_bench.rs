#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use criterion::{BatchSize, Criterion, black_box, criterion_group, criterion_main};
use graft_node::StateMachine;
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{
    Extent, ExtentWrite, MetaCommand, MetaReadRequest, MetaResponse, ROOT_INODE, StorageCodec,
};

fn bench_meta(c: &mut Criterion) {
    let inline_4k = vec![0x42u8; 4096];

    c.bench_function("meta_put_inline_4k", |b| {
        b.iter_batched(
            FsMetadataStateMachine::new,
            |mut sm| {
                black_box(sm.apply_command(MetaCommand::PutInline {
                    parent: ROOT_INODE,
                    name: "f.bin".into(),
                    data: inline_4k.clone(),
                    mode: 0o644,
                    now_ns: 1,
                }))
            },
            BatchSize::SmallInput,
        )
    });

    // Prepare a 1000-file directory for Lookup & ReadDir benchmarks.
    let mut sm_1k = FsMetadataStateMachine::new();
    for i in 0..1000u64 {
        sm_1k.apply_command(MetaCommand::PutInline {
            parent: ROOT_INODE,
            name: format!("file_{i:04}.txt"),
            data: b"x".to_vec(),
            mode: 0o644,
            now_ns: i,
        });
    }

    c.bench_function("meta_lookup_in_1000_files", |b| {
        b.iter(|| {
            black_box(sm_1k.query(&MetaReadRequest::Lookup {
                parent: ROOT_INODE,
                name: "file_0512.txt".into(),
            }))
        })
    });

    c.bench_function("meta_readdir_1000_entries", |b| {
        b.iter(|| {
            black_box(sm_1k.query(&MetaReadRequest::ReadDir {
                dir_ino: ROOT_INODE,
                cursor: None,
                limit: 1000,
            }))
        })
    });

    // CoW clone benchmark on a 16 MiB (4 extents) file.
    c.bench_function("meta_cow_clone_chunked", |b| {
        b.iter_batched(
            || {
                let mut sm = FsMetadataStateMachine::new();
                let ino = match sm.apply_command(MetaCommand::CreateFile {
                    parent: ROOT_INODE,
                    name: "src.bin".into(),
                    mode: 0o644,
                    now_ns: 1,
                }) {
                    MetaResponse::Inode(i) => i.ino,
                    other => panic!("{other:?}"),
                };
                let extents: Vec<ExtentWrite> = (0..4u64)
                    .map(|idx| ExtentWrite {
                        extent: Extent {
                            file_offset: idx * 4 * 1024 * 1024,
                            len: 4 * 1024 * 1024,
                            chunk_digest: [idx as u8 + 1; 32],
                            chunk_offset: 0,
                            codec: StorageCodec::Raw,
                        },
                        chunk_raw_size: 4 * 1024 * 1024,
                        replicas: vec![101, 102, 103],
                    })
                    .collect();
                sm.apply_command(MetaCommand::CommitExtents {
                    ino,
                    expected_gen: Some(1),
                    new_size: 16 * 1024 * 1024,
                    extents,
                    replace_all: true,
                    now_ns: 2,
                });
                (sm, ino)
            },
            |(mut sm, ino)| {
                black_box(sm.apply_command(MetaCommand::CowClone {
                    src_ino: ino,
                    dst_parent: ROOT_INODE,
                    dst_name: "clone.bin".into(),
                    now_ns: 3,
                }))
            },
            BatchSize::SmallInput,
        )
    });

    // Snapshot & restore 500 files.
    let mut sm_500 = FsMetadataStateMachine::new();
    for i in 0..500u64 {
        sm_500.apply_command(MetaCommand::PutInline {
            parent: ROOT_INODE,
            name: format!("item_{i:04}"),
            data: vec![0xAA; 128],
            mode: 0o644,
            now_ns: i,
        });
    }
    let snap_bytes = sm_500.snapshot();
    c.bench_function("meta_snapshot_and_restore_500_files", |b| {
        b.iter(|| {
            let bytes = sm_500.snapshot();
            let mut target = FsMetadataStateMachine::new();
            target.restore(black_box(&bytes)).unwrap();
            black_box(target);
        })
    });
    let _ = snap_bytes;
}

criterion_group!(benches, bench_meta);
criterion_main!(benches);
