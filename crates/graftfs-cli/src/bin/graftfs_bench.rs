//! Remote distributed benchmark driver (`graftfs-bench`) for multi-host GraftFS clusters.
#![allow(missing_docs)]

use clap::{Parser, Subcommand, ValueEnum};
use graft_core::NodeId;
use graft_multigroup::GroupId;
use graftfs_client::{
    ClientBuilder, GraftFsClient, MetadataTransport, TcpChunkTransport, TcpMetaTransport,
};
use graftfs_proto::{
    FsError, FsResult, MetaCommand, MetaReadRequest, MetaReadResponse, ROOT_INODE, ReadMode,
};
use serde::Serialize;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliReadMode {
    Linearizable,
    Follower,
}

#[derive(Debug, Parser)]
#[command(
    name = "graftfs-bench",
    version,
    about = "Remote distributed benchmark and fault-cycle driver for GraftFS"
)]
struct BenchCli {
    /// Comma-separated metadata RPC endpoints (`ID=HOST:PORT,...`).
    #[arg(
        long,
        default_value = "1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"
    )]
    meta: String,

    /// Optional output path to save a structured JSON summary report.
    #[arg(long)]
    json_out: Option<PathBuf>,

    #[command(subcommand)]
    command: BenchCmd,
}

#[derive(Debug, Subcommand)]
enum BenchCmd {
    /// Benchmark 1..=N sharded metadata scaling across concurrent writers and readers.
    ShardedScale {
        /// Number of Raft metadata shard groups (`1..=shards`).
        #[arg(long, default_value_t = 1)]
        shards: usize,
        /// Number of active tenants hashed across the shard count.
        #[arg(long, default_value_t = 1000)]
        tenants: usize,
        /// Number of concurrent writer tasks.
        #[arg(long, default_value_t = 32)]
        writers: usize,
        /// Number of concurrent reader tasks.
        #[arg(long, default_value_t = 32)]
        readers: usize,
        /// Inline value payload size in bytes (`<= 65536`).
        #[arg(long, default_value_t = 1024)]
        value_bytes: usize,
        /// Timed measurement duration in seconds per phase (write phase + read phase).
        #[arg(long, default_value_t = 15)]
        duration_secs: u64,
        /// Consistency mode for the read phase.
        #[arg(long, value_enum, default_value_t = CliReadMode::Linearizable)]
        read_mode: CliReadMode,
    },
    /// Benchmark concurrent large chunked file writes and hedged reads.
    ChunkTransfer {
        /// File size in MiB per sample.
        #[arg(long, default_value_t = 16)]
        file_mib: usize,
        /// Number of concurrent upload/download tasks.
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
        /// Total number of file writes and file reads to measure.
        #[arg(long, default_value_t = 100)]
        samples: usize,
        /// Target chunk replication factor.
        #[arg(long, default_value_t = 3)]
        replication_factor: usize,
        /// Verify full byte checksums during reads.
        #[arg(long, default_value_t = false)]
        verify: bool,
    },
    /// Run a continuous mixed workload soak with periodic telemetry and final data verification.
    Soak {
        /// Soak duration in seconds (default 14400 = 4 hours).
        #[arg(long, default_value_t = 14400)]
        duration_secs: u64,
        /// Number of concurrent mixed client workers.
        #[arg(long, default_value_t = 16)]
        concurrency: usize,
        /// Reporting interval in seconds.
        #[arg(long, default_value_t = 10)]
        report_interval_secs: u64,
        /// Inline payload size in bytes (`<= 65536`).
        #[arg(long, default_value_t = 4096)]
        value_bytes: usize,
        /// Number of metadata shard groups to distribute keys across.
        #[arg(long, default_value_t = 1)]
        shards: usize,
    },
    /// Execute repeated node kill/restart crash cycles under active writes and verify durability.
    CrashCycle {
        /// Number of crash-and-recovery cycles to execute.
        #[arg(long, default_value_t = 5)]
        cycles: usize,
        /// Number of acknowledged quorum writes to drive per cycle.
        #[arg(long, default_value_t = 50)]
        writes_per_cycle: usize,
        /// Shell command invoked (`sh -c ...`) to terminate a target cluster node mid-writes.
        #[arg(long)]
        kill_cmd: String,
        /// Shell command invoked (`sh -c ...`) to restart the terminated node.
        #[arg(long)]
        restart_cmd: String,
        /// Seconds to wait for restarted node recovery before verifying durability.
        #[arg(long, default_value_t = 3)]
        settle_secs: u64,
    },
}

#[derive(Debug, Clone, Serialize, Default)]
struct TelemetrySample {
    rss_mib: f64,
    proc_cpu_pct: f64,
    disk_read_bytes: Option<u64>,
    disk_write_bytes: Option<u64>,
    net_rx_bytes: Option<u64>,
    net_tx_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
struct TelemetryDelta {
    start_rss_mib: f64,
    end_rss_mib: f64,
    avg_client_cpu_pct: f64,
    disk_read_bytes_delta: Option<u64>,
    disk_write_bytes_delta: Option<u64>,
    net_rx_bytes_delta: Option<u64>,
    net_tx_bytes_delta: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
struct PhaseMetrics {
    label: String,
    samples: usize,
    wall_secs: f64,
    ops_per_sec: f64,
    mib_per_sec: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    p999_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
struct TenantSummary {
    active_tenants: usize,
    min_ops: u64,
    p50_ops: u64,
    max_ops: u64,
    jain_fairness: f64,
}

fn sample_telemetry() -> TelemetrySample {
    let pid = std::process::id().to_string();
    let (rss_mib, proc_cpu_pct) = Command::new("ps")
        .args(["-o", "rss=,%cpu=", "-p", &pid])
        .output()
        .ok()
        .map(|out| {
            let text = String::from_utf8_lossy(&out.stdout);
            let mut parts = text.split_whitespace();
            let kib: f64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0.0);
            let cpu: f64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0.0);
            (kib / 1024.0, cpu)
        })
        .unwrap_or((0.0, 0.0));

    let (disk_read_bytes, disk_write_bytes) = read_proc_io();
    let (net_rx_bytes, net_tx_bytes) = read_proc_net();
    TelemetrySample {
        rss_mib,
        proc_cpu_pct,
        disk_read_bytes,
        disk_write_bytes,
        net_rx_bytes,
        net_tx_bytes,
    }
}

fn read_proc_io() -> (Option<u64>, Option<u64>) {
    let Ok(text) = std::fs::read_to_string("/proc/self/io") else {
        return (None, None);
    };
    let mut r = None;
    let mut w = None;
    for line in text.lines() {
        if let Some(val) = line.strip_prefix("read_bytes:") {
            r = val.trim().parse().ok();
        } else if let Some(val) = line.strip_prefix("write_bytes:") {
            w = val.trim().parse().ok();
        }
    }
    (r, w)
}

fn read_proc_net() -> (Option<u64>, Option<u64>) {
    let Ok(text) = std::fs::read_to_string("/proc/net/dev") else {
        return (None, None);
    };
    let mut rx = 0u64;
    let mut tx = 0u64;
    let mut parsed_any = false;
    for line in text.lines().skip(2) {
        if let Some((iface, rest)) = line.split_once(':') {
            if iface.trim() == "lo" {
                continue;
            }
            let cols: Vec<&str> = rest.split_whitespace().collect();
            if cols.len() >= 9 {
                rx = rx.saturating_add(cols[0].parse().unwrap_or(0));
                tx = tx.saturating_add(cols[8].parse().unwrap_or(0));
                parsed_any = true;
            }
        }
    }
    if parsed_any {
        (Some(rx), Some(tx))
    } else {
        (None, None)
    }
}

fn delta_telemetry(a: &TelemetrySample, b: &TelemetrySample) -> TelemetryDelta {
    TelemetryDelta {
        start_rss_mib: a.rss_mib,
        end_rss_mib: b.rss_mib,
        avg_client_cpu_pct: (a.proc_cpu_pct + b.proc_cpu_pct) * 0.5,
        disk_read_bytes_delta: match (a.disk_read_bytes, b.disk_read_bytes) {
            (Some(x), Some(y)) => Some(y.saturating_sub(x)),
            _ => None,
        },
        disk_write_bytes_delta: match (a.disk_write_bytes, b.disk_write_bytes) {
            (Some(x), Some(y)) => Some(y.saturating_sub(x)),
            _ => None,
        },
        net_rx_bytes_delta: match (a.net_rx_bytes, b.net_rx_bytes) {
            (Some(x), Some(y)) => Some(y.saturating_sub(x)),
            _ => None,
        },
        net_tx_bytes_delta: match (a.net_tx_bytes, b.net_tx_bytes) {
            (Some(x), Some(y)) => Some(y.saturating_sub(x)),
            _ => None,
        },
    }
}

fn summarize_latencies(
    label: &str,
    latencies: &mut [Duration],
    wall: Duration,
    bytes_per_op: usize,
) -> PhaseMetrics {
    latencies.sort();
    let n = latencies.len();
    let wall_s = wall.as_secs_f64().max(1e-9);
    if n == 0 {
        return PhaseMetrics {
            label: label.to_string(),
            samples: 0,
            wall_secs: wall_s,
            ops_per_sec: 0.0,
            mib_per_sec: 0.0,
            p50_ms: 0.0,
            p95_ms: 0.0,
            p99_ms: 0.0,
            p999_ms: 0.0,
        };
    }
    let pct = |num: usize, den: usize| -> f64 {
        latencies[(n * num / den).min(n - 1)].as_secs_f64() * 1000.0
    };
    let ops_per_sec = n as f64 / wall_s;
    let mib_per_sec = (n as f64 * bytes_per_op as f64) / (1024.0 * 1024.0) / wall_s;
    PhaseMetrics {
        label: label.to_string(),
        samples: n,
        wall_secs: wall_s,
        ops_per_sec,
        mib_per_sec,
        p50_ms: pct(50, 100),
        p95_ms: pct(95, 100),
        p99_ms: pct(99, 100),
        p999_ms: pct(999, 1000),
    }
}

fn print_phase(m: &PhaseMetrics) {
    println!(
        "{:<36} | n={:<6} | {:>8.1} ops/s | {:>7.2} MiB/s | p50={:>7.3}ms p95={:>7.3}ms p99={:>7.3}ms p99.9={:>7.3}ms",
        m.label, m.samples, m.ops_per_sec, m.mib_per_sec, m.p50_ms, m.p95_ms, m.p99_ms, m.p999_ms
    );
}

fn summarize_tenants(counts: &[AtomicU64]) -> TenantSummary {
    let mut vals: Vec<u64> = counts
        .iter()
        .map(|c| c.load(Ordering::Relaxed))
        .filter(|&v| v > 0)
        .collect();
    if vals.is_empty() {
        return TenantSummary {
            active_tenants: 0,
            min_ops: 0,
            p50_ops: 0,
            max_ops: 0,
            jain_fairness: 1.0,
        };
    }
    vals.sort_unstable();
    let n = vals.len();
    let sum: f64 = vals.iter().map(|&v| v as f64).sum();
    let sq_sum: f64 = vals.iter().map(|&v| (v as f64) * (v as f64)).sum();
    let jain = if sq_sum > 0.0 {
        (sum * sum) / ((n as f64) * sq_sum)
    } else {
        1.0
    };
    TenantSummary {
        active_tenants: n,
        min_ops: vals[0],
        p50_ops: vals[n / 2],
        max_ops: vals[n - 1],
        jain_fairness: jain,
    }
}

fn parse_meta_endpoints(spec: &str) -> FsResult<Vec<(NodeId, SocketAddr)>> {
    let mut out = Vec::new();
    for (idx, item) in spec.split(',').filter(|s| !s.is_empty()).enumerate() {
        if let Some((id_str, addr_str)) = item.split_once('=') {
            let id: NodeId = id_str
                .parse()
                .map_err(|_| FsError::InvalidArgument(format!("invalid node id: {id_str}")))?;
            let addr: SocketAddr = addr_str
                .parse()
                .map_err(|_| FsError::InvalidArgument(format!("invalid addr: {addr_str}")))?;
            out.push((id, addr));
        } else {
            let addr: SocketAddr = item
                .parse()
                .map_err(|_| FsError::InvalidArgument(format!("invalid addr: {item}")))?;
            out.push(((idx + 1) as NodeId, addr));
        }
    }
    Ok(out)
}

fn maybe_write_json<T: Serialize>(path: &Option<PathBuf>, report: &T) -> FsResult<()> {
    if let Some(p) = path {
        if let Some(parent) = p.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let body = serde_json::to_string_pretty(report)
            .map_err(|e| FsError::Internal(format!("json serialize error: {e}")))?;
        std::fs::write(p, body)?;
    }
    Ok(())
}

fn build_client(
    endpoints: &[(NodeId, SocketAddr)],
    read_mode: ReadMode,
    replication_factor: usize,
    cache_ttl: Duration,
) -> GraftFsClient<TcpMetaTransport, TcpChunkTransport> {
    let meta = Arc::new(TcpMetaTransport::new(endpoints.to_vec()));
    let chunk = Arc::new(TcpChunkTransport::new());
    ClientBuilder::new()
        .replication_factor(replication_factor.max(1))
        .max_parallel_chunks(8)
        .read_mode(read_mode)
        .cache_ttl(cache_ttl)
        .build(meta, chunk)
}

type SharedKeyPool = Arc<Vec<Mutex<Vec<(GroupId, String, usize)>>>>;
type SoakOracle = Arc<Mutex<HashMap<(GroupId, String), (u64, u32)>>>;

#[derive(Serialize)]
struct ShardedReport {
    shards: usize,
    tenants: usize,
    writes: PhaseMetrics,
    write_tenants: TenantSummary,
    reads: PhaseMetrics,
    read_tenants: TenantSummary,
    telemetry: TelemetryDelta,
}

#[allow(clippy::too_many_arguments)]
async fn run_sharded_scale(
    endpoints: &[(NodeId, SocketAddr)],
    shards: usize,
    tenants: usize,
    writers: usize,
    readers: usize,
    value_bytes: usize,
    duration_secs: u64,
    read_mode: CliReadMode,
    json_out: &Option<PathBuf>,
) -> FsResult<()> {
    let shards = shards.max(1);
    let tenants = tenants.max(1);
    let meta = Arc::new(TcpMetaTransport::new(endpoints.to_vec()));
    let payload = vec![0x5Au8; value_bytes.min(64 * 1024)];

    // Warm leader caches and establish TCP connections across all shards.
    for gid in 1..=(shards as GroupId) {
        let resp = meta
            .send_write(
                gid,
                MetaCommand::PutInline {
                    parent: ROOT_INODE,
                    name: format!("__bench_warm_{gid}"),
                    data: payload.clone(),
                    mode: 0o644,
                    now_ns: 1,
                },
            )
            .await?;
        if let graftfs_proto::MetaResponse::Err(e) = resp {
            return Err(e);
        }
        let rresp = meta
            .send_read(
                gid,
                ReadMode::Linearizable,
                MetaReadRequest::Lookup {
                    parent: ROOT_INODE,
                    name: format!("__bench_warm_{gid}"),
                },
            )
            .await?;
        if let MetaReadResponse::Err(e) = rresp {
            return Err(e);
        }
    }

    let t_start_tel = sample_telemetry();
    let deadline = Instant::now() + Duration::from_secs(duration_secs.max(1));
    let write_counts: Arc<Vec<AtomicU64>> =
        Arc::new((0..tenants).map(|_| AtomicU64::new(0)).collect());
    let written_keys: SharedKeyPool = Arc::new(
        (0..writers.max(1))
            .map(|_| Mutex::new(Vec::new()))
            .collect(),
    );

    let mut w_set: JoinSet<FsResult<Vec<Duration>>> = JoinSet::new();
    let w_t0 = Instant::now();
    for wid in 0..writers.max(1) {
        let m = meta.clone();
        let p = payload.clone();
        let wc = write_counts.clone();
        let wk = written_keys.clone();
        w_set.spawn(async move {
            let mut lats = Vec::with_capacity(2048);
            let mut local_keys = Vec::with_capacity(512);
            let mut seq = 0u64;
            while Instant::now() < deadline {
                let tenant = (wid + seq as usize * writers.max(1)) % tenants;
                let gid = ((tenant % shards) + 1) as GroupId;
                let key = format!("s_{wid}_{seq}");
                let s = Instant::now();
                let resp = m
                    .send_write(
                        gid,
                        MetaCommand::PutInline {
                            parent: ROOT_INODE,
                            name: key.clone(),
                            data: p.clone(),
                            mode: 0o644,
                            now_ns: seq + 1,
                        },
                    )
                    .await?;
                if let graftfs_proto::MetaResponse::Err(e) = resp {
                    return Err(e);
                }
                lats.push(s.elapsed());
                wc[tenant].fetch_add(1, Ordering::Relaxed);
                if local_keys.len() < 4096 {
                    local_keys.push((gid, key, tenant));
                }
                seq += 1;
            }
            *wk[wid].lock().await = local_keys;
            Ok(lats)
        });
    }

    let mut w_lats = Vec::new();
    while let Some(res) = w_set.join_next().await {
        let part = res.map_err(|e| FsError::Internal(format!("writer join failed: {e}")))??;
        w_lats.extend(part);
    }
    let write_wall = w_t0.elapsed();
    let write_metrics = summarize_latencies(
        &format!("sharded_{shards}g_writes_{writers}c"),
        &mut w_lats,
        write_wall,
        payload.len(),
    );
    let write_tenants = summarize_tenants(&write_counts);

    let mut key_pool: Vec<(GroupId, String, usize)> = Vec::new();
    for slot in written_keys.iter() {
        for (gid, name, tenant) in slot.lock().await.iter() {
            key_pool.push((*gid, name.clone(), *tenant));
        }
    }
    if key_pool.is_empty() {
        for gid in 1..=(shards as GroupId) {
            key_pool.push((
                gid,
                format!("__bench_warm_{gid}"),
                (gid as usize - 1) % tenants,
            ));
        }
    }
    let key_pool = Arc::new(key_pool);

    let r_mode = match read_mode {
        CliReadMode::Linearizable => ReadMode::Linearizable,
        CliReadMode::Follower => ReadMode::FollowerSnapshot(u64::MAX / 2),
    };
    let read_counts: Arc<Vec<AtomicU64>> =
        Arc::new((0..tenants).map(|_| AtomicU64::new(0)).collect());
    let r_deadline = Instant::now() + Duration::from_secs(duration_secs.max(1));
    let mut r_set: JoinSet<FsResult<Vec<Duration>>> = JoinSet::new();
    let r_t0 = Instant::now();
    for rid in 0..readers.max(1) {
        let m = meta.clone();
        let pool = key_pool.clone();
        let rc = read_counts.clone();
        r_set.spawn(async move {
            let mut lats = Vec::with_capacity(8192);
            let mut seq = rid;
            while Instant::now() < r_deadline {
                let (gid, ref name, tenant) = pool[seq % pool.len()];
                let s = Instant::now();
                let resp = m
                    .send_read(
                        gid,
                        r_mode,
                        MetaReadRequest::Lookup {
                            parent: ROOT_INODE,
                            name: name.clone(),
                        },
                    )
                    .await?;
                if let MetaReadResponse::Err(e) = resp {
                    return Err(e);
                }
                lats.push(s.elapsed());
                rc[tenant].fetch_add(1, Ordering::Relaxed);
                seq = seq.wrapping_add(readers.max(1));
            }
            Ok(lats)
        });
    }

    let mut r_lats = Vec::new();
    while let Some(res) = r_set.join_next().await {
        let part = res.map_err(|e| FsError::Internal(format!("reader join failed: {e}")))??;
        r_lats.extend(part);
    }
    let read_wall = r_t0.elapsed();
    let read_metrics = summarize_latencies(
        &format!("sharded_{shards}g_reads_{readers}c"),
        &mut r_lats,
        read_wall,
        payload.len(),
    );
    let read_tenants = summarize_tenants(&read_counts);
    let telemetry = delta_telemetry(&t_start_tel, &sample_telemetry());

    println!(
        "\n=== GraftFS Distributed Sharded Benchmark (shards={shards}, tenants={tenants}) ==="
    );
    print_phase(&write_metrics);
    print_phase(&read_metrics);
    println!(
        "Write per-tenant ops (active={}): min={} p50={} max={} jain_fairness={:.4}",
        write_tenants.active_tenants,
        write_tenants.min_ops,
        write_tenants.p50_ops,
        write_tenants.max_ops,
        write_tenants.jain_fairness
    );
    println!(
        "Read  per-tenant ops (active={}): min={} p50={} max={} jain_fairness={:.4}",
        read_tenants.active_tenants,
        read_tenants.min_ops,
        read_tenants.p50_ops,
        read_tenants.max_ops,
        read_tenants.jain_fairness
    );
    println!(
        "Client telemetry: rss={:.1}->{:.1} MiB avg_cpu={:.1}% disk_rw={:?}/{:?} net_rxtx={:?}/{:?}",
        telemetry.start_rss_mib,
        telemetry.end_rss_mib,
        telemetry.avg_client_cpu_pct,
        telemetry.disk_read_bytes_delta,
        telemetry.disk_write_bytes_delta,
        telemetry.net_rx_bytes_delta,
        telemetry.net_tx_bytes_delta
    );

    let report = ShardedReport {
        shards,
        tenants,
        writes: write_metrics,
        write_tenants,
        reads: read_metrics,
        read_tenants,
        telemetry,
    };
    maybe_write_json(json_out, &report)?;
    Ok(())
}

#[derive(Serialize)]
struct ChunkTransferReport {
    file_mib: usize,
    concurrency: usize,
    samples: usize,
    writes: PhaseMetrics,
    reads: PhaseMetrics,
    telemetry: TelemetryDelta,
}

async fn run_chunk_transfer(
    endpoints: &[(NodeId, SocketAddr)],
    file_mib: usize,
    concurrency: usize,
    samples: usize,
    replication_factor: usize,
    verify: bool,
    json_out: &Option<PathBuf>,
) -> FsResult<()> {
    let client = Arc::new(build_client(
        endpoints,
        ReadMode::Linearizable,
        replication_factor,
        Duration::ZERO,
    ));
    let _ = client.mkdir_all("/bench_chunks").await?;
    let total_bytes = file_mib.max(1) * 1024 * 1024;
    let concurrency = concurrency.max(1);
    let samples = samples.max(1);

    let mut base = vec![0u8; total_bytes];
    for (i, b) in base.iter_mut().enumerate() {
        *b = ((i.wrapping_mul(17) ^ (i >> 9)) & 0xFF) as u8;
    }
    let base = Arc::new(base);
    let tel0 = sample_telemetry();
    let next_idx = Arc::new(AtomicU64::new(0));
    let expected_crcs: Arc<Mutex<HashMap<String, u32>>> = Arc::new(Mutex::new(HashMap::new()));

    let w_t0 = Instant::now();
    let mut w_set: JoinSet<FsResult<Vec<Duration>>> = JoinSet::new();
    for _ in 0..concurrency {
        let c = client.clone();
        let b = base.clone();
        let seq = next_idx.clone();
        let crc_map = expected_crcs.clone();
        w_set.spawn(async move {
            let mut local = Vec::new();
            let mut buf = (*b).clone();
            loop {
                let idx = seq.fetch_add(1, Ordering::Relaxed) as usize;
                if idx >= samples {
                    break;
                }
                let stamp = (idx as u64).wrapping_add(1).to_le_bytes();
                for off in (0..buf.len()).step_by(4 * 1024 * 1024) {
                    if off + 8 <= buf.len() {
                        buf[off..off + 8].copy_from_slice(&stamp);
                    }
                }
                let path = format!("/bench_chunks/obj_{}", idx % concurrency.max(8));
                let crc = crc32fast::hash(&buf);
                let s = Instant::now();
                c.write_file(&path, &buf).await?;
                local.push(s.elapsed());
                crc_map.lock().await.insert(path, crc);
            }
            Ok(local)
        });
    }
    let mut w_lats = Vec::with_capacity(samples);
    while let Some(res) = w_set.join_next().await {
        w_lats.extend(res.map_err(|e| FsError::Internal(format!("chunk writer join: {e}")))??);
    }
    let write_metrics = summarize_latencies(
        &format!("chunk_write_{file_mib}mib_c{concurrency}"),
        &mut w_lats,
        w_t0.elapsed(),
        total_bytes,
    );

    let read_seq = Arc::new(AtomicU64::new(0));
    let r_t0 = Instant::now();
    let mut r_set: JoinSet<FsResult<Vec<Duration>>> = JoinSet::new();
    for _ in 0..concurrency {
        let c = client.clone();
        let seq = read_seq.clone();
        let crc_map = expected_crcs.clone();
        r_set.spawn(async move {
            let mut local = Vec::new();
            loop {
                let idx = seq.fetch_add(1, Ordering::Relaxed) as usize;
                if idx >= samples {
                    break;
                }
                let path = format!("/bench_chunks/obj_{}", idx % concurrency.max(8));
                let s = Instant::now();
                let data = c.read_file(&path).await?;
                let elapsed = s.elapsed();
                if data.len() != total_bytes {
                    return Err(FsError::CorruptData(format!(
                        "size mismatch for {path}: expected {total_bytes}, got {}",
                        data.len()
                    )));
                }
                if verify
                    && let Some(&exp) = crc_map.lock().await.get(&path)
                    && crc32fast::hash(&data) != exp
                {
                    return Err(FsError::CorruptData(format!("crc mismatch on {path}")));
                }
                local.push(elapsed);
            }
            Ok(local)
        });
    }
    let mut r_lats = Vec::with_capacity(samples);
    while let Some(res) = r_set.join_next().await {
        r_lats.extend(res.map_err(|e| FsError::Internal(format!("chunk reader join: {e}")))??);
    }
    let read_metrics = summarize_latencies(
        &format!("chunk_read_{file_mib}mib_c{concurrency}"),
        &mut r_lats,
        r_t0.elapsed(),
        total_bytes,
    );
    let telemetry = delta_telemetry(&tel0, &sample_telemetry());

    println!(
        "\n=== GraftFS Distributed Chunk Transfer ({file_mib} MiB, concurrency={concurrency}, n={samples}) ==="
    );
    print_phase(&write_metrics);
    print_phase(&read_metrics);
    println!(
        "Client telemetry: rss={:.1}->{:.1} MiB avg_cpu={:.1}% net_rxtx={:?}/{:?}",
        telemetry.start_rss_mib,
        telemetry.end_rss_mib,
        telemetry.avg_client_cpu_pct,
        telemetry.net_rx_bytes_delta,
        telemetry.net_tx_bytes_delta
    );

    let report = ChunkTransferReport {
        file_mib,
        concurrency,
        samples,
        writes: write_metrics,
        reads: read_metrics,
        telemetry,
    };
    maybe_write_json(json_out, &report)?;
    Ok(())
}

#[derive(Serialize)]
struct SoakReport {
    duration_secs: u64,
    total_ops: u64,
    surviving_keys: usize,
    verified_ok: usize,
    telemetry: TelemetryDelta,
}

async fn run_soak(
    endpoints: &[(NodeId, SocketAddr)],
    duration_secs: u64,
    concurrency: usize,
    report_interval_secs: u64,
    value_bytes: usize,
    shards: usize,
    json_out: &Option<PathBuf>,
) -> FsResult<()> {
    let meta = Arc::new(TcpMetaTransport::new(endpoints.to_vec()));
    let oracle: SoakOracle = Arc::new(Mutex::new(HashMap::new()));
    let op_counter = Arc::new(AtomicU64::new(0));
    let running = Arc::new(AtomicBool::new(true));
    let val_len = value_bytes.min(64 * 1024);
    let shards = shards.max(1) as GroupId;
    let tel0 = sample_telemetry();
    let window_lats: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));

    println!(
        "\n=== GraftFS Distributed Soak ({duration_secs}s, concurrency={concurrency}, shards={shards}) ==="
    );
    println!("elapsed_s |  total_ops |  window_ops |  window_p99 | live_keys |  rss_mib");

    let mut workers: JoinSet<FsResult<()>> = JoinSet::new();
    for wid in 0..concurrency.max(1) {
        let m = meta.clone();
        let orc = oracle.clone();
        let ops = op_counter.clone();
        let run = running.clone();
        let wl = window_lats.clone();
        workers.spawn(async move {
            let mut rng_state = (wid as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA_1234;
            let mut buf = vec![0u8; val_len];
            while run.load(Ordering::Relaxed) {
                rng_state = rng_state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let slot = (rng_state >> 32) % 128;
                let gid = (slot % shards) + 1;
                let key = format!("soak_{wid}_{slot}");
                let action = (rng_state >> 16) % 100;

                let op_t0 = Instant::now();
                if action < 55 {
                    let seed = ops.fetch_add(1, Ordering::Relaxed) + 1;
                    buf[..8.min(val_len)].copy_from_slice(&seed.to_le_bytes()[..8.min(val_len)]);
                    let crc = crc32fast::hash(&buf);
                    let resp = m
                        .send_write(
                            gid,
                            MetaCommand::PutInline {
                                parent: ROOT_INODE,
                                name: key.clone(),
                                data: buf.clone(),
                                mode: 0o644,
                                now_ns: seed,
                            },
                        )
                        .await?;
                    if let graftfs_proto::MetaResponse::Err(e) = resp {
                        return Err(e);
                    }
                    orc.lock().await.insert((gid, key), (val_len as u64, crc));
                } else if action < 90 {
                    let expected = orc.lock().await.get(&(gid, key.clone())).copied();
                    let resp = m
                        .send_read(
                            gid,
                            ReadMode::Linearizable,
                            MetaReadRequest::Lookup {
                                parent: ROOT_INODE,
                                name: key.clone(),
                            },
                        )
                        .await?;
                    ops.fetch_add(1, Ordering::Relaxed);
                    if let (Some((exp_len, exp_crc)), MetaReadResponse::Inode(ino)) =
                        (expected, resp)
                        && let Some(data) = ino.inline_data
                        && (data.len() as u64 != exp_len || crc32fast::hash(&data) != exp_crc)
                    {
                        return Err(FsError::CorruptData(format!(
                            "soak checksum mismatch for ({gid}, {key})"
                        )));
                    }
                } else if orc.lock().await.remove(&(gid, key.clone())).is_some() {
                    let _ = m
                        .send_write(
                            gid,
                            MetaCommand::Unlink {
                                parent: ROOT_INODE,
                                name: key,
                                now_ns: 1,
                            },
                        )
                        .await?;
                    ops.fetch_add(1, Ordering::Relaxed);
                }
                wl.lock().await.push(op_t0.elapsed());
            }
            Ok(())
        });
    }

    let start = Instant::now();
    let end_at = start + Duration::from_secs(duration_secs.max(1));
    let mut prev_ops = 0u64;
    let mut prev_at = start;
    let interval = Duration::from_secs(report_interval_secs.max(1));
    while Instant::now() < end_at {
        tokio::time::sleep(interval.min(end_at.saturating_duration_since(Instant::now()))).await;
        let cur_ops = op_counter.load(Ordering::Relaxed);
        let dt = prev_at.elapsed().as_secs_f64().max(1e-6);
        let win_ops = (cur_ops - prev_ops) as f64 / dt;
        prev_ops = cur_ops;
        prev_at = Instant::now();

        let mut lats = {
            let mut g = window_lats.lock().await;
            std::mem::take(&mut *g)
        };
        lats.sort();
        let p99_ms = if lats.is_empty() {
            0.0
        } else {
            lats[(lats.len() * 99 / 100).min(lats.len() - 1)].as_secs_f64() * 1000.0
        };
        let live_keys = oracle.lock().await.len();
        let tel = sample_telemetry();
        println!(
            "{:>8.1}s | {:>10} | {:>9.1}/s | {:>9.2}ms | {:>9} | {:>8.1}",
            start.elapsed().as_secs_f64(),
            cur_ops,
            win_ops,
            p99_ms,
            live_keys,
            tel.rss_mib
        );
    }

    running.store(false, Ordering::Relaxed);
    while let Some(res) = workers.join_next().await {
        res.map_err(|e| FsError::Internal(format!("soak worker panic: {e}")))??;
    }

    let final_map = oracle.lock().await.clone();
    let mut verified_ok = 0usize;
    for ((gid, name), (exp_len, exp_crc)) in &final_map {
        let resp = meta
            .send_read(
                *gid,
                ReadMode::Linearizable,
                MetaReadRequest::Lookup {
                    parent: ROOT_INODE,
                    name: name.clone(),
                },
            )
            .await?;
        match resp {
            MetaReadResponse::Inode(ino) => {
                let data = ino.inline_data.ok_or_else(|| {
                    FsError::CorruptData(format!("missing inline data on {name}"))
                })?;
                if data.len() as u64 != *exp_len || crc32fast::hash(&data) != *exp_crc {
                    return Err(FsError::CorruptData(format!(
                        "final verification mismatch on ({gid}, {name})"
                    )));
                }
                verified_ok += 1;
            }
            other => {
                return Err(FsError::CorruptData(format!(
                    "surviving key ({gid}, {name}) missing on final verify: {other:?}"
                )));
            }
        }
    }

    let total_ops = op_counter.load(Ordering::Relaxed);
    let telemetry = delta_telemetry(&tel0, &sample_telemetry());
    println!(
        "Soak verification PASSED: {total_ops} ops, {verified_ok}/{} keys intact, RSS={:.1}->{:.1} MiB",
        final_map.len(),
        telemetry.start_rss_mib,
        telemetry.end_rss_mib
    );

    let report = SoakReport {
        duration_secs,
        total_ops,
        surviving_keys: final_map.len(),
        verified_ok,
        telemetry,
    };
    maybe_write_json(json_out, &report)?;
    Ok(())
}

#[derive(Serialize)]
struct CrashCycleReport {
    cycles: usize,
    total_acknowledged_writes: usize,
    verified_durable_keys: usize,
}

fn run_shell_hook(cmd: &str) -> FsResult<()> {
    let status = Command::new("sh")
        .args(["-c", cmd])
        .status()
        .map_err(|e| FsError::Internal(format!("failed running hook '{cmd}': {e}")))?;
    if !status.success() {
        return Err(FsError::Internal(format!(
            "hook command '{cmd}' exited with status {status}"
        )));
    }
    Ok(())
}

async fn run_crash_cycle(
    endpoints: &[(NodeId, SocketAddr)],
    cycles: usize,
    writes_per_cycle: usize,
    kill_cmd: &str,
    restart_cmd: &str,
    settle_secs: u64,
    json_out: &Option<PathBuf>,
) -> FsResult<()> {
    let client = Arc::new(build_client(
        endpoints,
        ReadMode::Linearizable,
        3,
        Duration::ZERO,
    ));
    let _ = client.mkdir_all("/crash_cycle").await?;
    let mut acknowledged: Vec<(String, u32, usize)> = Vec::new();

    for cycle in 1..=cycles.max(1) {
        let mid = writes_per_cycle.max(2) / 2;
        for j in 0..writes_per_cycle.max(2) {
            if j == mid {
                run_shell_hook(kill_cmd)?;
            }
            let path = format!("/crash_cycle/c{cycle}_k{j}");
            let mut payload = vec![((cycle * 31 + j) & 0xFF) as u8; 4096];
            payload[0..8].copy_from_slice(&(cycle as u64).to_le_bytes());
            payload[8..16].copy_from_slice(&(j as u64).to_le_bytes());
            let crc = crc32fast::hash(&payload);
            if client.write_file(&path, &payload).await.is_ok() {
                acknowledged.push((path, crc, payload.len()));
            }
        }
        run_shell_hook(restart_cmd)?;
        tokio::time::sleep(Duration::from_secs(settle_secs.max(1))).await;

        for (path, exp_crc, exp_len) in &acknowledged {
            let data = client.read_file(path).await?;
            if data.len() != *exp_len || crc32fast::hash(&data) != *exp_crc {
                return Err(FsError::CorruptData(format!(
                    "durability verification failed for acknowledged key {path}"
                )));
            }
        }
        println!(
            "Cycle {cycle}/{cycles}: verified all {} acknowledged writes durable after kill+restart",
            acknowledged.len()
        );
    }

    let report = CrashCycleReport {
        cycles,
        total_acknowledged_writes: acknowledged.len(),
        verified_durable_keys: acknowledged.len(),
    };
    maybe_write_json(json_out, &report)?;
    Ok(())
}

async fn run() -> FsResult<()> {
    let cli = BenchCli::parse();
    let endpoints = parse_meta_endpoints(&cli.meta)?;
    match cli.command {
        BenchCmd::ShardedScale {
            shards,
            tenants,
            writers,
            readers,
            value_bytes,
            duration_secs,
            read_mode,
        } => {
            run_sharded_scale(
                &endpoints,
                shards,
                tenants,
                writers,
                readers,
                value_bytes,
                duration_secs,
                read_mode,
                &cli.json_out,
            )
            .await
        }
        BenchCmd::ChunkTransfer {
            file_mib,
            concurrency,
            samples,
            replication_factor,
            verify,
        } => {
            run_chunk_transfer(
                &endpoints,
                file_mib,
                concurrency,
                samples,
                replication_factor,
                verify,
                &cli.json_out,
            )
            .await
        }
        BenchCmd::Soak {
            duration_secs,
            concurrency,
            report_interval_secs,
            value_bytes,
            shards,
        } => {
            run_soak(
                &endpoints,
                duration_secs,
                concurrency,
                report_interval_secs,
                value_bytes,
                shards,
                &cli.json_out,
            )
            .await
        }
        BenchCmd::CrashCycle {
            cycles,
            writes_per_cycle,
            kill_cmd,
            restart_cmd,
            settle_secs,
        } => {
            run_crash_cycle(
                &endpoints,
                cycles,
                writes_per_cycle,
                &kill_cmd,
                &restart_cmd,
                settle_secs,
                &cli.json_out,
            )
            .await
        }
    }
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}
