#!/bin/bash
# Self-contained 3-way comparison: baseline (weighted 3:2:2) vs Glia HRA vs evolved adaptive.
#
# How it works:
#   1. Build clean BLIS → blis_baseline  (original WeightedScoring.Route with 3:2:2)
#   2. Patch sim/routing.go with Glia HRA algorithm → blis_glia
#   3. Patch sim/routing.go with evolved adaptive algorithm → blis_evolved
#   4. Restore sim/routing.go to original
#   5. Run all workloads with all three binaries using --routing-policy weighted
#
# Works on any BLIS clone — no branch dependency.
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
RESULTS="$SCRIPT_DIR/results"
WORKLOADS="$SCRIPT_DIR/workloads"
ALGORITHM="$SCRIPT_DIR/algorithm"
SIM_DIR="$REPO_ROOT/sim"

# Safety: restore patched files on any exit (build failure, ctrl-c, etc.)
cleanup() {
  if [ -f "$SIM_DIR/routing.go.bundle_backup" ]; then
    mv "$SIM_DIR/routing.go.bundle_backup" "$SIM_DIR/routing.go"
    echo "  Restored sim/routing.go (cleanup)"
  fi
  if [ -f "$SIM_DIR/routing_adaptive.go.bundle_backup" ]; then
    mv "$SIM_DIR/routing_adaptive.go.bundle_backup" "$SIM_DIR/routing_adaptive.go"
    echo "  Restored sim/routing_adaptive.go (cleanup)"
  fi
}
trap cleanup EXIT

BLIS_BASELINE="$REPO_ROOT/blis_baseline"
BLIS_GLIA="$REPO_ROOT/blis_glia"
BLIS_EVOLVED="$REPO_ROOT/blis_evolved"

mkdir -p "$RESULTS"
cd "$REPO_ROOT"

# --- Helper: backup and restore sim/routing.go ---
backup() {
  cp "$SIM_DIR/routing.go" "$SIM_DIR/routing.go.bundle_backup"
  if [ -f "$SIM_DIR/routing_adaptive.go" ]; then
    mv "$SIM_DIR/routing_adaptive.go" "$SIM_DIR/routing_adaptive.go.bundle_backup"
  fi
}

restore() {
  mv "$SIM_DIR/routing.go.bundle_backup" "$SIM_DIR/routing.go"
  if [ -f "$SIM_DIR/routing_adaptive.go.bundle_backup" ]; then
    mv "$SIM_DIR/routing_adaptive.go.bundle_backup" "$SIM_DIR/routing_adaptive.go"
  fi
}

# --- Step 1: Build baseline binary from clean source ---
echo "=== Building baseline BLIS (original weighted scoring) ==="
go build -o "$BLIS_BASELINE" main.go
echo "  Built: blis_baseline"

# --- Step 2: Build Glia binary ---
echo "=== Patching sim/routing.go with Glia HRA ==="
backup
cp "$ALGORITHM/glia.go" "$SIM_DIR/routing.go"
echo "  Building Glia BLIS..."
go build -o "$BLIS_GLIA" main.go
echo "  Built: blis_glia"
restore
echo "  Restored sim/routing.go"

# --- Step 3: Build evolved binary ---
echo "=== Patching sim/routing.go with evolved adaptive algorithm ==="
backup
cp "$ALGORITHM/routing.go" "$SIM_DIR/routing.go"
echo "  Building evolved BLIS..."
go build -o "$BLIS_EVOLVED" main.go
echo "  Built: blis_evolved"
restore
echo "  Restored sim/routing.go"

# --- Step 4: Run workloads ---

# Calibrated to match real vLLM on 4x H100-SXM-80GB
COMMON="\
  --model Qwen/Qwen3-14B \
  --hardware H100 \
  --tp 1 \
  --latency-model trained-physics \
  --num-instances 4 \
  --block-size-in-tokens 64 \
  --gpu-memory-utilization 0.95 \
  --total-kv-blocks 4719 \
  --max-num-scheduled-tokens 2048 \
  --max-num-running-reqs 256 \
  --max-model-len 40960 \
  --snapshot-refresh-interval 50000 \
  --cache-signal-delay 50000 \
  --routing-policy weighted \
  --routing-scorers precise-prefix-cache:3,queue-depth:2,kv-utilization:2"

echo ""
echo "=== Baseline runs (original weighted 3:2:2) ==="
for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  echo "  Running baseline: $wl"
  $BLIS_BASELINE run $COMMON --workload-spec "$WORKLOADS/${wl}.yaml" \
    > "$RESULTS/baseline_${wl}.txt" 2>&1
  echo "    Done"
done

echo ""
echo "=== Glia HRA runs ==="
for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  echo "  Running glia: $wl"
  $BLIS_GLIA run $COMMON --workload-spec "$WORKLOADS/${wl}.yaml" \
    > "$RESULTS/glia_${wl}.txt" 2>&1
  echo "    Done"
done

echo ""
echo "=== Evolved adaptive runs ==="
for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  echo "  Running evolved: $wl"
  $BLIS_EVOLVED run $COMMON --workload-spec "$WORKLOADS/${wl}.yaml" \
    > "$RESULTS/adaptive_${wl}.txt" 2>&1
  echo "    Done"
done

# Clean up binaries
rm -f "$BLIS_BASELINE" "$BLIS_GLIA" "$BLIS_EVOLVED"

echo ""
echo "All 9 runs complete. Results in: $RESULTS/"
echo "Run: bash compare.sh"
