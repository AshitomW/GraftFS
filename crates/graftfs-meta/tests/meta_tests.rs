#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use graft_node::StateMachine;
use graftfs_meta::FsMetadataStateMachine;
use graftfs_proto::{
    Extent, ExtentWrite, FileKind, FsError, MetaCommand, MetaReadRequest, MetaReadResponse,
    MetaResponse, ROOT_INODE, StorageCodec,
};

#[test]
fn test_namespace_inline_files_and_snapshots() {
    let mut sm = FsMetadataStateMachine::new();

    let dir_resp = sm.apply_command(MetaCommand::Mkdir {
        parent: ROOT_INODE,
        name: "docs".into(),
        mode: 0o755,
        now_ns: 100,
    });
    let dir = match dir_resp {
        MetaResponse::Inode(i) => i,
        other => panic!("expected dir inode, got {other:?}"),
    };
    assert_eq!(dir.kind, FileKind::Directory);

    let file_resp = sm.apply_command(MetaCommand::PutInline {
        parent: dir.ino,
        name: "hello.txt".into(),
        data: b"hello graftfs".to_vec(),
        mode: 0o644,
        now_ns: 200,
    });
    let file = match file_resp {
        MetaResponse::Inode(i) => i,
        other => panic!("expected file inode, got {other:?}"),
    };
    assert_eq!(
        file.inline_data.as_deref(),
        Some(b"hello graftfs".as_slice())
    );

    match sm.query(&MetaReadRequest::ResolvePath("/docs/hello.txt".into())) {
        MetaReadResponse::Inode(found) => assert_eq!(found.ino, file.ino),
        other => panic!("resolve failed: {other:?}"),
    }

    // Snapshot & restore fidelity.
    let snap = sm.snapshot();
    let mut restored = FsMetadataStateMachine::new();
    restored.restore(&snap).unwrap();
    match restored.query(&MetaReadRequest::ResolvePath("/docs/hello.txt".into())) {
        MetaReadResponse::Inode(found) => {
            assert_eq!(
                found.inline_data.as_deref(),
                Some(b"hello graftfs".as_slice())
            )
        }
        other => panic!("restored resolve failed: {other:?}"),
    }
}

#[test]
fn test_extents_generation_fencing_cow_clone_and_gc_tombstones() {
    let mut sm = FsMetadataStateMachine::new();

    let f_ino = match sm.apply_command(MetaCommand::CreateFile {
        parent: ROOT_INODE,
        name: "big.bin".into(),
        mode: 0o644,
        now_ns: 10,
    }) {
        MetaResponse::Inode(i) => i,
        other => panic!("{other:?}"),
    };

    let d1 = [0x11u8; 32];
    let d2 = [0x22u8; 32];

    let committed = sm.apply_command(MetaCommand::CommitExtents {
        ino: f_ino.ino,
        expected_gen: Some(f_ino.generation),
        new_size: 8192,
        extents: vec![ExtentWrite {
            extent: Extent {
                file_offset: 0,
                len: 8192,
                chunk_digest: d1,
                chunk_offset: 0,
                codec: StorageCodec::Raw,
            },
            chunk_raw_size: 8192,
            replicas: vec![1, 2, 3],
        }],
        replace_all: true,
        now_ns: 20,
    });
    let updated = match committed {
        MetaResponse::Inode(i) => i,
        other => panic!("{other:?}"),
    };
    assert_eq!(updated.generation, 2);

    // Stale expected_gen must be fenced.
    assert!(matches!(
        sm.apply_command(MetaCommand::CommitExtents {
            ino: f_ino.ino,
            expected_gen: Some(1),
            new_size: 4096,
            extents: Vec::new(),
            replace_all: true,
            now_ns: 25,
        }),
        MetaResponse::Err(FsError::GenerationMismatch {
            expected: 1,
            actual: 2
        })
    ));

    // CoW clone shares d1 with refcount=2.
    let clone = match sm.apply_command(MetaCommand::CowClone {
        src_ino: f_ino.ino,
        dst_parent: ROOT_INODE,
        dst_name: "big_clone.bin".into(),
        now_ns: 30,
    }) {
        MetaResponse::Inode(i) => i,
        other => panic!("{other:?}"),
    };
    match sm.query(&MetaReadRequest::GetChunkMeta(d1)) {
        MetaReadResponse::ChunkMeta(cm) => assert_eq!(cm.refcount, 2),
        other => panic!("{other:?}"),
    }

    // Overwrite original with d2 -> d1 refcount drops to 1 (still live because of clone!).
    sm.apply_command(MetaCommand::CommitExtents {
        ino: f_ino.ino,
        expected_gen: Some(updated.generation),
        new_size: 8192,
        extents: vec![ExtentWrite {
            extent: Extent {
                file_offset: 0,
                len: 8192,
                chunk_digest: d2,
                chunk_offset: 0,
                codec: StorageCodec::Raw,
            },
            chunk_raw_size: 8192,
            replicas: vec![1, 2, 3],
        }],
        replace_all: true,
        now_ns: 40,
    });
    match sm.query(&MetaReadRequest::GetChunkMeta(d1)) {
        MetaReadResponse::ChunkMeta(cm) => assert_eq!(cm.refcount, 1),
        other => panic!("{other:?}"),
    }

    // Unlink clone -> d1 enters quarantined state with refcount 0.
    sm.apply_command(MetaCommand::Unlink {
        parent: ROOT_INODE,
        name: "big_clone.bin".into(),
        now_ns: 50,
    });
    assert_eq!(clone.generation, 1);
    sm.apply_command(MetaCommand::AdvanceGcEpoch);
    match sm.query(&MetaReadRequest::ListReapableTombstones {
        current_epoch: 2,
        min_age_ns: 100,
        now_ns: 200,
    }) {
        MetaReadResponse::ReapableTombstones(list) => {
            assert_eq!(list.len(), 1);
            assert_eq!(list[0].digest, d1);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn test_cross_shard_2pc_rename_lifecycle() {
    let mut src_shard = FsMetadataStateMachine::new();
    let mut dst_shard = FsMetadataStateMachine::new();

    let file = match src_shard.apply_command(MetaCommand::PutInline {
        parent: ROOT_INODE,
        name: "move_me.txt".into(),
        data: b"cross-shard-payload".to_vec(),
        mode: 0o644,
        now_ns: 10,
    }) {
        MetaResponse::Inode(i) => i,
        other => panic!("{other:?}"),
    };

    // Phase 1: Prepare on source shard.
    let (moved_inode, extents) =
        match src_shard.apply_command(MetaCommand::PrepareCrossShardRename {
            txn_id: 99,
            src_parent: ROOT_INODE,
            src_name: "move_me.txt".into(),
            dst_group: 2,
            dst_parent: ROOT_INODE,
            dst_name: "moved.txt".into(),
        }) {
            MetaResponse::PreparedRename { inode, extents } => (inode, extents),
            other => panic!("{other:?}"),
        };
    assert_eq!(moved_inode.ino, file.ino);

    // Concurrent unlink while prepared must be blocked.
    assert!(matches!(
        src_shard.apply_command(MetaCommand::Unlink {
            parent: ROOT_INODE,
            name: "move_me.txt".into(),
            now_ns: 15,
        }),
        MetaResponse::Err(FsError::Overloaded(_))
    ));

    // Phase 2: Commit target on destination shard (idempotent).
    assert_eq!(
        dst_shard.apply_command(MetaCommand::CommitCrossShardRenameTarget {
            txn_id: 99,
            dst_parent: ROOT_INODE,
            dst_name: "moved.txt".into(),
            inode: moved_inode.clone(),
            extents: extents.clone(),
        }),
        MetaResponse::Ok
    );
    assert_eq!(
        dst_shard.apply_command(MetaCommand::CommitCrossShardRenameTarget {
            txn_id: 99,
            dst_parent: ROOT_INODE,
            dst_name: "moved.txt".into(),
            inode: moved_inode,
            extents,
        }),
        MetaResponse::Ok
    );

    // Phase 3: Finalize source shard.
    assert_eq!(
        src_shard.apply_command(MetaCommand::FinalizeCrossShardRename {
            txn_id: 99,
            now_ns: 20,
        }),
        MetaResponse::Ok
    );
    assert!(matches!(
        src_shard.query(&MetaReadRequest::Lookup {
            parent: ROOT_INODE,
            name: "move_me.txt".into(),
        }),
        MetaReadResponse::Err(FsError::NotFound(_))
    ));
    match dst_shard.query(&MetaReadRequest::Lookup {
        parent: ROOT_INODE,
        name: "moved.txt".into(),
    }) {
        MetaReadResponse::Inode(i) => {
            assert_eq!(
                i.inline_data.as_deref(),
                Some(b"cross-shard-payload".as_slice())
            )
        }
        other => panic!("{other:?}"),
    }
}
