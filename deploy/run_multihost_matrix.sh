#!/usr/bin/env bash
# Runs the 1 / 4 / 16 / 64 shard-group comparison and concurrent chunk benchmarks
# across 3 independent physical/VM hosts reachable over SSH with dedicated SSD paths.
#
# Required environment variables:
#   HOST1, HOST2, HOST3   IP addresses of the 3 storage hosts (SSH key auth configured)
# Optional environment variables:
#   SSH_USER              SSH username (default: current $USER)
#   REMOTE_BIN_DIR        Directory containing `graftfs` binary on all 3 hosts (default: /usr/local/bin)
#   DATA_ROOT             Dedicated SSD mount point on each host (default: /var/lib/graftfs-bench)
#   LOCAL_BENCH_BIN       Path to local `graftfs-bench` binary (default: ./target/release/graftfs-bench)
#   RESULTS_DIR           Directory to write JSON reports & host telemetry (default: ./multihost-results)
#   DURATION_SECS         Seconds per sharded-scale phase (default: 20)
#   TENANTS               Active tenant count (default: 1000)

set -euo pipefail

: "${HOST1:?Set HOST1 to node-1 IP}"
: "${HOST2:?Set HOST2 to node-2 IP}"
: "${HOST3:?Set HOST3 to node-3 IP}"

SSH_USER="${SSH_USER:-$USER}"
REMOTE_BIN_DIR="${REMOTE_BIN_DIR:-/usr/local/bin}"
DATA_ROOT="${DATA_ROOT:-/var/lib/graftfs-bench}"
LOCAL_BENCH_BIN="${LOCAL_BENCH_BIN:-./target/release/graftfs-bench}"
RESULTS_DIR="${RESULTS_DIR:-./multihost-results}"
DURATION_SECS="${DURATION_SECS:-20}"
TENANTS="${TENANTS:-1000}"

mkdir -p "$RESULTS_DIR"

PEERS="1=${HOST1}:7001,2=${HOST2}:7002,3=${HOST3}:7003"
META_SPEC="1=${HOST1}:7101,2=${HOST2}:7102,3=${HOST3}:7103"
CHUNKS_SPEC="101=${HOST1}:7201@rack-0/zone-0,102=${HOST2}:7202@rack-1/zone-1,103=${HOST3}:7203@rack-2/zone-2"

stop_all() {
  for h in "$HOST1" "$HOST2" "$HOST3"; do
    ssh -o BatchMode=yes "${SSH_USER}@${h}" \
      "pkill -f 'graftfs (meta-node|chunk-node)' || true" >/dev/null 2>&1 || true
  done
}
trap stop_all EXIT

sample_remote_stats() {
  local label="$1"
  for idx in 1 2 3; do
    local h_var="HOST${idx}"
    local h="${!h_var}"
    ssh -o BatchMode=yes "${SSH_USER}@${h}" \
      "echo '=== host=${idx} (${h}) ${label} ==='; uptime; iostat -xd 1 2 2>/dev/null | tail -n 10 || true; cat /proc/net/dev 2>/dev/null || true" \
      >> "${RESULTS_DIR}/${label}_host${idx}.txt" || true
  done
}

start_cluster() {
  local shards="$1"
  stop_all
  sleep 1

  local hosts=("$HOST1" "$HOST2" "$HOST3")
  for i in 0 1 2; do
    local id=$((i + 1))
    local cid=$((101 + i))
    local h="${hosts[$i]}"
    local raft_port=$((7001 + i))
    local rpc_port=$((7101 + i))
    local chunk_port=$((7201 + i))
    local coord_flag=""
    if [ "$id" -eq 1 ]; then
      coord_flag="--coordinator --meta-rpc-peers ${META_SPEC}"
    fi

    ssh -o BatchMode=yes "${SSH_USER}@${h}" bash -s <<EOF
set -euo pipefail
rm -rf "${DATA_ROOT}/node-${id}"
mkdir -p "${DATA_ROOT}/node-${id}/chunk" "${DATA_ROOT}/node-${id}/meta" "${DATA_ROOT}/logs"
nohup "${REMOTE_BIN_DIR}/graftfs" chunk-node \
  --id "${cid}" \
  --listen "0.0.0.0:${chunk_port}" \
  --data-dir "${DATA_ROOT}/node-${id}/chunk" \
  >"${DATA_ROOT}/logs/chunk-${cid}.log" 2>&1 &
nohup "${REMOTE_BIN_DIR}/graftfs" meta-node \
  --id "${id}" \
  --raft-addr "0.0.0.0:${raft_port}" \
  --rpc-addr "0.0.0.0:${rpc_port}" \
  --peers "${PEERS}" \
  --data-dir "${DATA_ROOT}/node-${id}/meta" \
  --shards "${shards}" \
  --chunk-nodes "${CHUNKS_SPEC}" \
  ${coord_flag} \
  >"${DATA_ROOT}/logs/meta-${id}.log" 2>&1 &
EOF
  done
  sleep 4
}

for shards in 1 4 16 64; do
  echo ">>> Running ${shards}-shard multi-host scale experiment..."
  start_cluster "$shards"
  sample_remote_stats "shards_${shards}_pre"
  "$LOCAL_BENCH_BIN" --meta "$META_SPEC" --json-out "${RESULTS_DIR}/sharded_${shards}g.json" \
    sharded-scale \
    --shards "$shards" \
    --tenants "$TENANTS" \
    --writers 32 \
    --readers 32 \
    --duration-secs "$DURATION_SECS"
  sample_remote_stats "shards_${shards}_post"
done

echo ">>> Running concurrent chunk transfer benchmark (16 MiB x 100, c=4)..."
"$LOCAL_BENCH_BIN" --meta "$META_SPEC" --json-out "${RESULTS_DIR}/chunk_transfer.json" \
  chunk-transfer --file-mib 16 --concurrency 4 --samples 100 --verify

echo ">>> Multi-host matrix complete. Reports saved to ${RESULTS_DIR}/"

