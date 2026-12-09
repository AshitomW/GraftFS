#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use graftfs_proto::codec::{lz4_compress_block, lz4_decompress_block};
use graftfs_proto::{FrameHeader, Opcode, compress_adaptive};

fn pseudo_random_bytes(len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut x = 0x9E37_79B9u32;
    for _ in 0..len {
        x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        out.push((x >> 24) as u8);
    }
    out
}

fn bench_proto(c: &mut Criterion) {
    let compressible: Vec<u8> = (0..65_536).map(|i| ((i / 16) % 26 + 65) as u8).collect();
    let compressed = lz4_compress_block(&compressible);
    let incompressible = pseudo_random_bytes(65_536);

    let mut group = c.benchmark_group("graftfs_proto");
    group.throughput(Throughput::Bytes(65_536));

    group.bench_function("lz4_compress_64k_compressible", |b| {
        b.iter(|| black_box(lz4_compress_block(black_box(&compressible))))
    });

    group.bench_function("lz4_decompress_64k", |b| {
        b.iter(|| black_box(lz4_decompress_block(black_box(&compressed), 65_536).unwrap()))
    });

    group.bench_function("lz4_adaptive_64k_random", |b| {
        b.iter(|| black_box(compress_adaptive(black_box(&incompressible))))
    });
    group.finish();

    let hdr = FrameHeader {
        opcode: Opcode::ChunkPut,
        meta_len: 128,
        payload_len: 4 * 1024 * 1024,
        req_id: 42,
    };
    c.bench_function("wire_frame_header_roundtrip", |b| {
        b.iter(|| {
            let bytes = hdr.to_bytes();
            black_box(FrameHeader::from_bytes(black_box(&bytes)).unwrap())
        })
    });
}

criterion_group!(benches, bench_proto);
criterion_main!(benches);
