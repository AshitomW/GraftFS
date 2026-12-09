#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use graftfs_chunk::DiskChunkStore;
use graftfs_chunk::container::encode_chunk;
use graftfs_proto::DEFAULT_SUBBLOCK_SIZE;
use tempfile::tempdir;

fn pseudo_random_bytes(len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut x = 0x1234_5678u32;
    for _ in 0..len {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        out.push((x >> 24) as u8);
    }
    out
}

fn bench_chunk(c: &mut Criterion) {
    let compressible: Vec<u8> = (0..1_048_576).map(|i| ((i / 32) % 32) as u8).collect();
    let incompressible_1m = pseudo_random_bytes(1_048_576);
    let incompressible_4m = pseudo_random_bytes(4 * 1024 * 1024);

    let mut enc_group = c.benchmark_group("graftfs_chunk_encode");
    enc_group.throughput(Throughput::Bytes(1_048_576));
    enc_group.bench_function("encode_chunk_1mib_compressible", |b| {
        b.iter(|| black_box(encode_chunk(black_box(&compressible), DEFAULT_SUBBLOCK_SIZE).unwrap()))
    });
    enc_group.bench_function("encode_chunk_1mib_incompressible", |b| {
        b.iter(|| {
            black_box(encode_chunk(black_box(&incompressible_1m), DEFAULT_SUBBLOCK_SIZE).unwrap())
        })
    });
    enc_group.finish();

    let dir = tempdir().unwrap();
    let store = DiskChunkStore::open(dir.path()).unwrap();
    let (d_1m, _) = store.put(None, &incompressible_1m).unwrap();
    let (d_4m, _) = store.put(None, &incompressible_4m).unwrap();

    let mut read_group = c.benchmark_group("graftfs_chunk_disk_read");
    read_group.throughput(Throughput::Bytes(1_048_576));
    read_group.bench_function("disk_chunk_read_full_1mib", |b| {
        b.iter(|| black_box(store.get(black_box(&d_1m), 0, None).unwrap().unwrap()))
    });
    read_group.finish();

    let mut sb_group = c.benchmark_group("graftfs_chunk_subblock");
    sb_group.throughput(Throughput::Bytes(4096));
    sb_group.bench_function("disk_chunk_read_subblock_4k_from_4mib", |b| {
        b.iter(|| {
            black_box(
                store
                    .get(black_box(&d_4m), 2 * 1024 * 1024 + 4096, Some(4096))
                    .unwrap()
                    .unwrap(),
            )
        })
    });
    sb_group.finish();
}

criterion_group!(benches, bench_chunk);
criterion_main!(benches);
