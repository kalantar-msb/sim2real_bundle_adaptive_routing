#!/bin/bash
# 3-way comparison: baseline (weighted 3:2:2) vs Glia HRA vs evolved adaptive routing
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RESULTS="$SCRIPT_DIR/results"

# Extract cluster-level mean E2E (ms) from JSON output
get_mean_e2e() {
  local file=$1
  awk '/"instance_id": "cluster"/{found=1} found && /"e2e_mean_ms"/{
    sub(/.*: /, ""); sub(/,.*/, ""); printf "%.0f\n", $0; exit
  }' "$file"
}

# Extract cluster-level mean TTFT (ms) from JSON output
get_mean_ttft() {
  local file=$1
  awk '/"instance_id": "cluster"/{found=1} found && /"ttft_mean_ms"/{
    sub(/.*: /, ""); sub(/,.*/, ""); printf "%.1f\n", $0; exit
  }' "$file"
}

# Extract cache hit rate
get_cache_hit_rate() {
  local file=$1
  grep "Cache Hit Rate:" "$file" | awk '{print $NF}'
}

# Extract per-instance completed requests (space-separated, instances only)
get_per_instance() {
  local file=$1
  awk '/"instance_id"/{id=$0} /"completed_requests"/{
    if (id !~ /cluster/) { sub(/.*: /, ""); sub(/,.*/, ""); printf "%s ", $0 }
  }' "$file"
}

# Compute delta percentage
delta() {
  local base=$1 treat=$2
  if [ -n "$base" ] && [ -n "$treat" ] && [ "$base" -gt 0 ] 2>/dev/null; then
    awk "BEGIN { printf \"%+.1f%%\", ($treat - $base) / $base * 100 }"
  else
    echo "--"
  fi
}

delta_f() {
  local base=$1 treat=$2
  if [ -n "$base" ] && [ -n "$treat" ] 2>/dev/null; then
    awk "BEGIN { if ($base > 0) printf \"%+.1f%%\", ($treat - $base) / $base * 100; else print \"--\" }"
  else
    echo "--"
  fi
}

printf "\n"
printf "╔═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════╗\n"
printf "║   Qwen3-14B: Weighted 3:2:2 vs Glia HRA vs Evolved Adaptive (trained-physics, 4x H100 TP=1)                                  ║\n"
printf "╚═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════╝\n"

printf "\n"
printf "%-22s │ %8s │ %8s │ %8s │ %11s │ %11s\n" \
  "Workload" "Base E2E" "Glia E2E" "Evol E2E" "Glia vs Base" "Evol vs Base"
printf "───────────────────────┼──────────┼──────────┼──────────┼─────────────┼─────────────\n"

for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  baseline="$RESULTS/baseline_${wl}.txt"
  glia="$RESULTS/glia_${wl}.txt"
  treatment="$RESULTS/adaptive_${wl}.txt"

  b_e2e=$(get_mean_e2e "$baseline" 2>/dev/null)
  g_e2e=$(get_mean_e2e "$glia" 2>/dev/null)
  t_e2e=$(get_mean_e2e "$treatment" 2>/dev/null)

  g_delta=$(delta "$b_e2e" "$g_e2e")
  t_delta=$(delta "$b_e2e" "$t_e2e")

  printf "%-22s │ %6sms │ %6sms │ %6sms │ %11s │ %11s\n" \
    "$wl" "${b_e2e:-  --}" "${g_e2e:-  --}" "${t_e2e:-  --}" "$g_delta" "$t_delta"
done

printf "\n"
printf "%-22s │ %8s │ %8s │ %8s │ %11s │ %11s\n" \
  "Workload" "BaseTTFT" "GliaTTFT" "EvolTTFT" "Glia vs Base" "Evol vs Base"
printf "───────────────────────┼──────────┼──────────┼──────────┼─────────────┼─────────────\n"

for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  baseline="$RESULTS/baseline_${wl}.txt"
  glia="$RESULTS/glia_${wl}.txt"
  treatment="$RESULTS/adaptive_${wl}.txt"

  b_ttft=$(get_mean_ttft "$baseline" 2>/dev/null)
  g_ttft=$(get_mean_ttft "$glia" 2>/dev/null)
  t_ttft=$(get_mean_ttft "$treatment" 2>/dev/null)

  g_delta=$(delta_f "$b_ttft" "$g_ttft")
  t_delta=$(delta_f "$b_ttft" "$t_ttft")

  printf "%-22s │ %6sms │ %6sms │ %6sms │ %11s │ %11s\n" \
    "$wl" "${b_ttft:-  --}" "${g_ttft:-  --}" "${t_ttft:-  --}" "$g_delta" "$t_delta"
done

printf "\n"
printf "%-22s │ %8s │ %8s │ %8s\n" \
  "Workload" "Base CHR" "Glia CHR" "Evol CHR"
printf "───────────────────────┼──────────┼──────────┼──────────\n"

for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  baseline="$RESULTS/baseline_${wl}.txt"
  glia="$RESULTS/glia_${wl}.txt"
  treatment="$RESULTS/adaptive_${wl}.txt"

  b_cache=$(get_cache_hit_rate "$baseline" 2>/dev/null)
  g_cache=$(get_cache_hit_rate "$glia" 2>/dev/null)
  t_cache=$(get_cache_hit_rate "$treatment" 2>/dev/null)

  printf "%-22s │ %8s │ %8s │ %8s\n" \
    "$wl" "${b_cache:---}" "${g_cache:---}" "${t_cache:---}"
done

printf "\n"
printf "Per-instance completed requests (load balance check):\n"
printf "%-22s │ %-24s │ %-24s │ %s\n" "Workload" "Baseline" "Glia" "Evolved"
printf "───────────────────────┼──────────────────────────┼──────────────────────────┼─────────────────────────\n"

for wl in w1_prefix_heavy w2_cold_burst w3_prefix_critical; do
  baseline="$RESULTS/baseline_${wl}.txt"
  glia="$RESULTS/glia_${wl}.txt"
  treatment="$RESULTS/adaptive_${wl}.txt"

  b_inst=$(get_per_instance "$baseline" 2>/dev/null)
  g_inst=$(get_per_instance "$glia" 2>/dev/null)
  t_inst=$(get_per_instance "$treatment" 2>/dev/null)

  printf "%-22s │ %-24s │ %-24s │ %s\n" "$wl" "$b_inst" "$g_inst" "$t_inst"
done

printf "\n"
printf "Negative delta = better than baseline. CHR = Cache Hit Rate.\n"
printf "\n"
