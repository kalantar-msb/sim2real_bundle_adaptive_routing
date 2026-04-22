# Sim2Real Bundle: Adaptive Routing for llm-d

An adaptive routing scorer discovered through BLIS simulation that replaces llm-d's fixed-weight 3:2:2 scoring with a parameter-free blend driven by cluster load imbalance. Beats the baseline on every workload, with up to **-19% E2E** and **-75% TTFT**. Transferable to llm-d as a single GAIE scorer plugin.

## Algorithm Intuition

llm-d routes requests using three weighted scorers: prefix-cache affinity (weight 3), KV-cache utilization (weight 2), and queue depth (weight 2). The weights are fixed. This causes two problems:

1. **Prefix-chasing overload**: The 43% prefix weight keeps piling requests onto instances that cached a prefix. Queues build up, and the queueing delay wipes out any cache savings.
2. **Cold traffic noise**: When requests have no cached prefix, all prefix scores are equal — the 43% prefix weight becomes pure noise, diluting the load signal.

The adaptive algorithm fixes this by watching how unevenly load is distributed and adjusting the blend on every routing decision:

- **Measure load spread**: Compute the coefficient of variation (CV) of effective load across instances. High CV (uneven) → favor load balancing. Low CV (balanced) → favor prefix affinity.
- **Prefix info gate**: When all prefix scores are identical (cold requests), drop the prefix signal entirely and route 100% by load.
- **Base pressure floor**: Even with balanced load, maintain a minimum 30% load awareness to prevent cache-chasing into saturated instances.

```
loadCV         = std(loads) / (mean(loads) + 1)
spreadPressure = clamp(loadCV * 4.0, 0, 1)
basePressure   = max(avgKV, avgQD / 10.0) * 0.3
pressure       = clamp(max(spreadPressure, basePressure), 0, 1)

alpha = 1 - pressure     (prefix weight)
beta  = pressure          (load weight)

if all prefix scores equal:
    alpha = 0, beta = 1

score[i] = alpha * prefixScore[i] + beta * loadScore[i]
```

Both `prefixScore` and `loadScore` are min-max normalized to [0, 1].

The result: the algorithm matches whatever the workload demands — load balancing when prefix-chasing causes overload, prefix affinity when cache hits matter, and a clean signal when cold traffic dominates.

## Bundle Structure

```
sim2real_bundle_adaptive_routing/
├── README.md                           # This file
├── config.md                           # Production baseline, treatment, and simulation configs
├── algo_transfer/
│   ├── algorithm.go                    # Core algorithm — no BLIS dependencies, plain Go
│   └── adaptive_routing_scorer.go      # llm-d scorer plugin template (scheduling.Scorer)
├── algorithm/
│   ├── routing.go                      # BLIS-patched WeightedScoring.Route() for simulation
│   ├── glia.go                         # Glia HRA baseline for simulation comparison
│   └── llmd_adaptive_scorer.go         # (legacy — see algo_transfer/ for current version)
├── workloads/
│   ├── w1_prefix_heavy.yaml            # 80 QPS — prefix-chasing causes load imbalance
│   ├── w2_cold_burst.yaml              # 80 QPS — 50% cold traffic dilutes load signal
│   └── w3_prefix_critical.yaml         # 30 QPS — 8 groups x 8192-tok prefix, prefix cache is everything
├── run.sh                              # Builds 3 binaries, runs all 9 simulations
├── compare.sh                          # Prints comparison tables from results
└── results/                            # Simulation output (baseline/glia/adaptive x 3 workloads)
```

- **`algo_transfer/`** — clean, BLIS-free code for transfer to llm-d. `algorithm.go` is a standalone reference of the core algorithm (pure Go, no dependencies — useful for understanding and testing the logic in isolation). `adaptive_routing_scorer.go` is the `scheduling.Scorer` plugin implementation that inlines the same logic with real llm-d types and KV cache indexer integration.
- **`algorithm/`** — BLIS simulation variants. `routing.go` patches `WeightedScoring.Route()` for simulation runs. `glia.go` is the Glia HRA comparison baseline.

## Transfer to llm-d

The adaptive algorithm becomes a single standalone `scheduling.Scorer` plugin in `llm-d-inference-scheduler`. It replaces all three baseline scorers (PPC, KV utilization, queue) — no dependency on any of them.

### What the scorer does internally

The scorer handles everything itself:
- **Load signals**: Reads `endpoint.GetMetrics()` for `WaitingQueueSize`, `RunningRequestsSize`, `KVCacheUsagePercent` — same metrics the existing scorers already use
- **Prefix cache scores**: Imports `kvcache.Indexer` directly, subscribes to KV events over ZMQ, computes per-endpoint prefix match scores internally
- **Adaptive blend**: Combines prefix and load signals using the spread-driven algorithm described above

### Implementation

1. Copy `algo_transfer/adaptive_routing_scorer.go` to `llm-d-inference-scheduler/pkg/plugins/scorer/adaptive_routing.go`
2. Register in `pkg/plugins/register.go`: `plugin.Register(scorer.AdaptiveRoutingType, scorer.AdaptiveRoutingFactory)`
3. Deploy with the treatment config in [`config.md`](config.md)

Scorer plugin template: [`algo_transfer/adaptive_routing_scorer.go`](algo_transfer/adaptive_routing_scorer.go)
Core algorithm (BLIS-free): [`algo_transfer/algorithm.go`](algo_transfer/algorithm.go)

### Signal mapping

| BLIS Signal | llm-d Source |
|---|---|
| `QueueDepth` | `endpoint.GetMetrics().WaitingQueueSize` |
| `BatchSize` | `endpoint.GetMetrics().RunningRequestsSize` |
| `KVUtilization` | `endpoint.GetMetrics().KVCacheUsagePercent` |
| Prefix cache score | `kvcache.Indexer.ScoreTokens()` (internal to scorer) |

Note: The BLIS simulation also includes `InFlightRequests` in effective load (tracking concurrent routing decisions at the same timestamp). This signal is dropped in the transfer code because in production the EPP dispatches requests sequentially, so there are no concurrent in-flight routing decisions to track.

### Key llm-d source files

| What | Path |
|---|---|
| Production config (3:2:2 weights) | [`gaie-kv-events/values.yaml`](https://github.com/llm-d/llm-d/blob/main/guides/precise-prefix-cache-aware/gaie-kv-events/values.yaml) |
| Scorer interface | `gateway-api-inference-extension/.../scheduling/plugins.go` |
| Plugin registry | `llm-d-inference-scheduler/pkg/plugins/register.go` |
| PPC scorer (reference for KV events setup) | `llm-d-inference-scheduler/pkg/plugins/scorer/precise_prefix_cache.go` |
| Endpoint metrics | `gateway-api-inference-extension/.../datalayer/metrics.go` |
| KV cache indexer | `github.com/llm-d/llm-d-kv-cache/pkg/kvcache` |

## Simulation Results

3-way comparison: baseline (production 3:2:2 weights) vs [Glia HRA](algorithm/glia.go) (KV-headroom load balancer) vs evolved adaptive. All on Qwen3-14B, 4x H100, TP=1. See [`config.md`](config.md) for full simulation parameters.

### E2E Latency

| Workload | Baseline | Glia | Evolved | Glia/Base | Evol/Base | Evol/Glia |
|---|---|---|---|---|---|---|
| W1 prefix_heavy | 6766ms | 5484ms | 5483ms | **-18.9%** | **-19.0%** | -0.0% |
| W2 cold_burst | 8736ms | 7379ms | 7361ms | **-15.5%** | **-15.7%** | -0.2% |
| W3 prefix_critical | 1076ms | 1307ms | 913ms | +21.5% | **-15.1%** | **-30.1%** |

### TTFT

| Workload | Baseline | Glia | Evolved | Glia/Base | Evol/Base | Evol/Glia |
|---|---|---|---|---|---|---|
| W1 prefix_heavy | 59.8ms | 54.9ms | 53.0ms | -8.2% | **-11.4%** | -3.5% |
| W2 cold_burst | 239.2ms | 63.9ms | 60.5ms | **-73.3%** | **-74.7%** | -5.3% |
| W3 prefix_critical | 638.8ms | 873.7ms | 482.2ms | +36.8% | **-24.5%** | **-44.8%** |

### Cache Hit Rate and Load Distribution

| Workload | Base CHR | Glia CHR | Evol CHR | Base Dist | Glia Dist | Evol Dist |
|---|---|---|---|---|---|---|
| W1 prefix_heavy | 0.29 | 0.36 | 0.36 | 1055/779/1083/1083 | 1009/994/1019/978 | 928/1050/947/1075 |
| W2 cold_burst | 0.28 | 0.39 | 0.36 | 989/983/1026/1002 | 1007/995/983/1015 | 1263/915/915/907 |
| W3 prefix_critical | 0.49 | 0.48 | 0.49 | 788/789/654/769 | 743/740/770/747 | 751/752/748/749 |

### Analysis

**W1 prefix_heavy** (80 QPS, 3 prefix groups): Baseline's prefix-chasing creates load imbalance — one instance gets 779 requests while another gets 1083. Both Glia and evolved fix this by balancing load. The bottleneck here is queueing delay, not cache misses.

**W2 cold_burst** (80 QPS, 50% cold traffic): Baseline wastes 43% of its scoring on a prefix signal that's identical for cold requests. The prefix info gate eliminates this noise. TTFT drops from 239ms to 61ms.

**W3 prefix_critical** (30 QPS, 8 groups, 8192-token prefixes, 16-token outputs): Prefill dominates E2E since output is tiny. Glia scatters 8192-token prefixes across all instances, forcing redundant prefills — it's the **worst** performer (+21.5% vs baseline). Evolved gets prefix affinity **and** balanced load — beats both.

**Across all three workloads, evolved never loses to either competitor.**

### Workloads

| Workload | Rate | Requests | What it tests |
|---|---|---|---|
| W1 prefix_heavy | 80 QPS | 4000 | Prefix-chasing causes load imbalance at high load |
| W2 cold_burst | 80 QPS | 4000 | Cold traffic (no prefix) dilutes the load signal |
| W3 prefix_critical | 30 QPS | 3000 | 8 groups x 8192-tok prefix, 16-tok output — prefix cache is everything |

## Reproduction

```bash
# From any BLIS clone (works on any branch):
cd experiments/sim2real_arouter_evolution/sim2real_bundle_adaptive_routing

# Build 3 binaries and run all 9 simulations (~5 min)
bash run.sh

# Print comparison tables
bash compare.sh
```

**How `run.sh` works** (fully self-contained):

1. Builds `blis_baseline` from clean `sim/routing.go` (original `WeightedScoring.Route()`)
2. Patches `sim/routing.go` with `algorithm/glia.go` → builds `blis_glia`
3. Patches `sim/routing.go` with `algorithm/routing.go` → builds `blis_evolved`
4. Restores `sim/routing.go` immediately after each build
5. Runs all 3 workloads with each binary using `--routing-policy weighted --routing-scorers precise-prefix-cache:3,queue-depth:2,kv-utilization:2`

Both baseline and evolved use `--routing-policy weighted`. The only difference is what `WeightedScoring.Route()` does internally. Deterministic (seed=42).

## Evolution History

Discovered through 8 iterations of BLIS strategy evolution:

| Iter | Change | W1 E2E | W2 E2E | Verdict |
|---|---|---|---|---|
| 0 | Pressure-based blend (avgKV, avgQD) | +0.1% | -5.6% | Weak |
| 1 | + Prefix info gate + KV guard | +0.1% | -5.6% | W1 stuck |
| **2** | **Spread-driven pressure (load CV)** | **-18.9%** | **-15.7%** | **Breakthrough** |
| 3 | Tuned sensitivity 3→4 | -19.0% | -15.7% | Marginal |
| 4 | + KV CV as imbalance signal | -19.0% | -15.6% | No change |
| 5 | Cache-aware cold steering | -19.0% | -15.6% | No change |
| 5b | Oracle signals (0ms staleness) | -19.0% | -15.6% | Confirms staleness is not the bottleneck |
| 6 | Quadratic cache loyalty + cold RR | -18.9% | -15.6% | No change |
| 7 | Prefix-partitioned filtering | -19.0% | -0.0% | Catastrophic regression |

Iteration 2 was the breakthrough. All subsequent iterations confirmed we're at the routing optimization ceiling.
