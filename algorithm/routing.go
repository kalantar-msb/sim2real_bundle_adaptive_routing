package sim

import (
	"fmt"
	"math"
	"math/rand"
)

// RoutingSnapshot is a lightweight view of instance state for policy decisions.
// Populated by CachedSnapshotProvider reading InstanceSimulator query methods,
// with InFlightRequests injected by buildRouterState() at the cluster level.
// Used by both AdmissionPolicy and RoutingPolicy.
// Timestamp is intentionally excluded: snapshot freshness is managed by
// CachedSnapshotProvider and is not a policy concern.
type RoutingSnapshot struct {
	ID               string
	QueueDepth       int
	BatchSize        int
	KVUtilization    float64
	FreeKVBlocks     int64
	CacheHitRate     float64
	InFlightRequests int    // Requests dispatched to this instance but not yet completed
	Model            string // Model served by this instance; used by buildRouterState() for per-model filtering
	GPUType          string  // GPU hardware type (e.g. "A100-80GB"); populated by buildRouterState() from instance config
	TPDegree         int     // Tensor-parallel degree; populated by buildRouterState() from instance config
	CostPerHour           float64 // Node pool cost in $/hr; populated by buildRouterState() from NodePool.CostPerHour
	TotalKvCapacityTokens int64   // Total KV cache capacity in tokens (TotalBlocks × BlockSizeTokens); used by V2SaturationAnalyzer
	KvTokensInUse         int64   // Current KV cache occupancy in tokens (UsedBlocks × BlockSizeTokens); used by V2SaturationAnalyzer
}

// EffectiveLoad returns the total effective load on this instance:
// QueueDepth + BatchSize + InFlightRequests.
// Used by routing policies and counterfactual scoring for consistent load calculations.
func (s RoutingSnapshot) EffectiveLoad() int {
	return s.QueueDepth + s.BatchSize + s.InFlightRequests
}

// NewRoutingSnapshot creates a RoutingSnapshot with the given instance ID.
// All numeric fields are zero-valued. Used for initial snapshot creation;
// field-by-field refresh via CachedSnapshotProvider.Snapshot() is a separate concern.
func NewRoutingSnapshot(id string) RoutingSnapshot {
	if id == "" {
		panic("NewRoutingSnapshot: id must not be empty")
	}
	return RoutingSnapshot{ID: id}
}

// RoutingDecision encapsulates the routing decision for a request.
type RoutingDecision struct {
	TargetInstance string             // Instance ID to route to (must match a snapshot ID)
	Reason         string             // Human-readable explanation
	Scores         map[string]float64 // Instance ID → composite score (nil for policies without scoring)
	// Priority is a one-shot cluster-level priority hint applied before instance injection.
	// Zero (default) means defer to instance-level PriorityPolicy entirely.
	// Non-zero value sets req.Priority for initial queue ordering only — the instance-level
	// PriorityPolicy recomputes priority each step, so this hint affects first-step scheduling
	// but does not persist. This is intentional: it allows priority to evolve over time
	// (e.g., SLOBasedPriority ages requests) while giving routing a way to influence initial placement.
	Priority float64
}

// NewRoutingDecision creates a RoutingDecision with the given target and reason.
// Scores is nil and Priority is 0.0 (defer to instance-level PriorityPolicy).
// This is the canonical constructor for policies that do not produce per-instance scores.
func NewRoutingDecision(target string, reason string) RoutingDecision {
	if target == "" {
		panic("NewRoutingDecision: target must not be empty")
	}
	return RoutingDecision{
		TargetInstance: target,
		Reason:         reason,
	}
}

// NewRoutingDecisionWithScores creates a RoutingDecision with target, reason, and per-instance scores.
// Priority is 0.0 (defer to instance-level PriorityPolicy).
// Used by scoring-based routing policies (e.g., WeightedScoring).
func NewRoutingDecisionWithScores(target string, reason string, scores map[string]float64) RoutingDecision {
	if target == "" {
		panic("NewRoutingDecisionWithScores: target must not be empty")
	}
	return RoutingDecision{
		TargetInstance: target,
		Reason:         reason,
		Scores:         scores,
	}
}

// RoutingPolicy decides which instance should handle a request.
// Implementations receive request and cluster-wide state via *RouterState.
type RoutingPolicy interface {
	Route(req *Request, state *RouterState) RoutingDecision
}

// RoundRobin routes requests in round-robin order across instances.
type RoundRobin struct {
	counter int
}

// Route implements RoutingPolicy for RoundRobin.
func (rr *RoundRobin) Route(req *Request, state *RouterState) RoutingDecision {
	snapshots := state.Snapshots
	if len(snapshots) == 0 {
		panic("RoundRobin.Route: empty snapshots")
	}
	target := snapshots[rr.counter%len(snapshots)]
	rr.counter++
	return NewRoutingDecision(target.ID, fmt.Sprintf("round-robin[%d]", rr.counter-1))
}

// LeastLoaded routes requests to the instance with minimum (QueueDepth + BatchSize + InFlightRequests).
// InFlightRequests prevents pile-on at high request rates where multiple routing decisions
// occur at the same timestamp before instance events process (#175).
// Ties are broken randomly when rng is non-nil; by first occurrence (lowest index) when rng is nil.
type LeastLoaded struct {
	rng *rand.Rand
}

// Route implements RoutingPolicy for LeastLoaded.
func (ll *LeastLoaded) Route(req *Request, state *RouterState) RoutingDecision {
	snapshots := state.Snapshots
	if len(snapshots) == 0 {
		panic("LeastLoaded.Route: empty snapshots")
	}

	// Pass 1: find minimum load
	minLoad := snapshots[0].EffectiveLoad()
	for i := 1; i < len(snapshots); i++ {
		if load := snapshots[i].EffectiveLoad(); load < minLoad {
			minLoad = load
		}
	}

	// Pass 2: collect all instances tied at minimum load
	var tied []int
	for i, snap := range snapshots {
		if snap.EffectiveLoad() == minLoad {
			tied = append(tied, i)
		}
	}

	// Random tie-breaking when rng is non-nil; positional (first) when nil.
	idx := tied[0]
	if len(tied) > 1 && ll.rng != nil {
		idx = tied[ll.rng.Intn(len(tied))]
	}

	return NewRoutingDecision(snapshots[idx].ID, fmt.Sprintf("least-loaded (load=%d)", minLoad))
}

// observerFunc is called after each routing decision to update stateful scorer state.
// Used by scorers like prefix-affinity that track routing history.
type observerFunc func(req *Request, targetInstance string)

// WeightedScoring routes requests using a composable scorer pipeline.
//
// Each scorer evaluates all instances on a [0,1] scale. Scores are combined
// with configurable weights: composite = Σ clamp(s_i) × w_i, then argmax.
//
// Available scorers: prefix-affinity (proportional prefix match ratio),
// precise-prefix-cache (min-max normalization of actual KV cache hits),
// no-hit-lru (cold request distribution to least-recently-used instances),
// queue-depth (min-max normalization of QueueDepth),
// kv-utilization (1 - KVUtilization), load-balance (1/(1 + EffectiveLoad)).
// See sim/routing_*.go for scorer implementations.
//
// Stateful scorers (prefix-affinity, no-hit-lru) register observers that update internal
// state after each routing decision. Observers are called after argmax selection.
//
// Higher scores are preferred. Ties broken randomly when rng is non-nil;
// by first occurrence (lowest index) when rng is nil.
type WeightedScoring struct {
	scorers   []scorerFunc
	weights   []float64 // normalized to sum to 1.0
	observers []observerFunc
	rng       *rand.Rand
	cacheFn   cacheQueryFn // EVOLVE-BLOCK: added for adaptive routing prefix cache queries
}

// ===========================================================================
// EVOLVE-BLOCK START — Spread-Driven Adaptive Routing
//
// Replaces the original fixed-weight scorer pipeline with an adaptive blend
// that uses load coefficient of variation (CV) to dynamically weight prefix
// affinity vs load balancing.
//
// Discovered through 8 iterations of BLIS strategy evolution.
// See experiments/sim2real_arouter_evolution/strategy-evolution/findings.md
//
// Results vs baseline 3:2:2 (4x H100, Qwen3-14B):
//   W1 (prefix_heavy): -18.9% E2E
//   W2 (cold_burst):   -15.7% E2E, -74.6% TTFT
//   W3 (kv_pressure):  -2.5% E2E (prefix affinity preserved)
//   W4 (balanced):     -0.1% E2E (zero regression)
//
// Sim2Real: deploy as a single GAIE scorer plugin in llm-d.
// Signal mapping (BLIS → llm-d):
//   QueueDepth       → endpoint.GetMetrics().WaitingQueueSize
//   BatchSize        → endpoint.GetMetrics().RunningQueueSize
//   InFlightRequests → active-request-scorer's per-endpoint count
//   KVUtilization    → endpoint.GetMetrics().KVCacheUsagePercent
//   cacheQueryFn     → precise-prefix-cache scorer (min-max normalized)
// ===========================================================================

// Route implements RoutingPolicy for WeightedScoring using adaptive blend.
func (ws *WeightedScoring) Route(req *Request, state *RouterState) RoutingDecision {
	snapshots := state.Snapshots
	if len(snapshots) == 0 {
		panic("WeightedScoring.Route: empty snapshots")
	}

	// Adaptive routing constants (parameter-free defaults)
	const spreadSensitivity = 4.0 // CV multiplier: CV of 0.25 → full load-balancing
	const qdCeiling = 10.0        // QD at which base pressure saturates

	n := float64(len(snapshots))

	// === Pass 1: Cluster-level signals ===
	var sumQD, sumKV, sumLoad float64
	loads := make([]float64, len(snapshots))
	for i, snap := range snapshots {
		sumQD += float64(snap.QueueDepth)
		sumKV += snap.KVUtilization
		load := float64(snap.EffectiveLoad())
		loads[i] = load
		sumLoad += load
	}
	avgQD := sumQD / n
	avgKV := sumKV / n
	meanLoad := sumLoad / n

	// Load CV: coefficient of variation = std / (mean + 1)
	// +1 avoids division by zero when cluster is idle.
	var sumSq float64
	for _, l := range loads {
		diff := l - meanLoad
		sumSq += diff * diff
	}
	stdLoad := math.Sqrt(sumSq / n)
	loadCV := stdLoad / (meanLoad + 1)

	// Spread-driven pressure: high CV → high pressure → load balancing dominates.
	spreadPressure := loadCV * spreadSensitivity
	if spreadPressure > 1 {
		spreadPressure = 1
	}

	// Base pressure floor from mean KV and QD (dampened to 30% contribution).
	qdPressure := avgQD / qdCeiling
	if qdPressure > 1.0 {
		qdPressure = 1.0
	}
	basePressure := avgKV
	if qdPressure > basePressure {
		basePressure = qdPressure
	}
	basePressure *= 0.3

	// Effective pressure: max of spread-driven and dampened base.
	pressure := spreadPressure
	if basePressure > pressure {
		pressure = basePressure
	}
	if pressure > 1 {
		pressure = 1
	}

	// === Pass 2a: Prefix scores (min-max normalized) ===
	prefixRaw := make(map[string]int, len(snapshots))
	minPrefix, maxPrefix := math.MaxInt, 0
	for _, snap := range snapshots {
		count := 0
		if ws.cacheFn != nil && req != nil {
			if fn, ok := ws.cacheFn[snap.ID]; ok && fn != nil {
				count = fn(req.InputTokens)
			}
		}
		prefixRaw[snap.ID] = count
		if count < minPrefix {
			minPrefix = count
		}
		if count > maxPrefix {
			maxPrefix = count
		}
	}
	prefixScores := make(map[string]float64, len(snapshots))
	prefixHasDifferentiation := (maxPrefix != minPrefix)
	for _, snap := range snapshots {
		if !prefixHasDifferentiation {
			prefixScores[snap.ID] = 1.0
		} else {
			prefixScores[snap.ID] = float64(prefixRaw[snap.ID]-minPrefix) / float64(maxPrefix-minPrefix)
		}
	}

	// === Pass 2b: Load scores (effective load, inverted min-max) ===
	minLoad, maxLoad := loads[0], loads[0]
	for _, l := range loads[1:] {
		if l < minLoad {
			minLoad = l
		}
		if l > maxLoad {
			maxLoad = l
		}
	}
	loadScores := make(map[string]float64, len(snapshots))
	for i, snap := range snapshots {
		if maxLoad == minLoad {
			loadScores[snap.ID] = 1.0
		} else {
			loadScores[snap.ID] = (maxLoad - loads[i]) / (maxLoad - minLoad)
		}
	}

	// === Pass 3: Adaptive blend ===
	// Prefix information gate: zero variance → pure load score.
	alpha := 1.0 - pressure
	beta := pressure
	if !prefixHasDifferentiation {
		alpha = 0
		beta = 1.0
	}

	scores := make(map[string]float64, len(snapshots))
	for _, snap := range snapshots {
		scores[snap.ID] = alpha*prefixScores[snap.ID] + beta*loadScores[snap.ID]
	}

	// === Argmax with random tie-breaking ===
	bestScore := math.Inf(-1)
	for _, snap := range snapshots {
		if scores[snap.ID] > bestScore {
			bestScore = scores[snap.ID]
		}
	}
	var tied []int
	for i, snap := range snapshots {
		if scores[snap.ID] == bestScore {
			tied = append(tied, i)
		}
	}
	bestIdx := tied[0]
	if len(tied) > 1 && ws.rng != nil {
		bestIdx = tied[ws.rng.Intn(len(tied))]
	}

	// Notify observers (stateful scorers like prefix-affinity update their state).
	for _, obs := range ws.observers {
		obs(req, snapshots[bestIdx].ID)
	}

	return NewRoutingDecisionWithScores(
		snapshots[bestIdx].ID,
		fmt.Sprintf("weighted-adaptive (pressure=%.2f, cv=%.2f, score=%.3f)", pressure, loadCV, bestScore),
		scores,
	)
}

// ===========================================================================
// EVOLVE-BLOCK END — Spread-Driven Adaptive Routing
// ===========================================================================

// AlwaysBusiest routes requests to the instance with maximum (QueueDepth + BatchSize + InFlightRequests).
// Pathological template for testing load imbalance detection.
// Ties broken by first occurrence in snapshot order (lowest index).
type AlwaysBusiest struct{}

// Route implements RoutingPolicy for AlwaysBusiest.
func (ab *AlwaysBusiest) Route(_ *Request, state *RouterState) RoutingDecision {
	snapshots := state.Snapshots
	if len(snapshots) == 0 {
		panic("AlwaysBusiest.Route: empty snapshots")
	}

	maxLoad := snapshots[0].EffectiveLoad()
	target := snapshots[0]

	for i := 1; i < len(snapshots); i++ {
		load := snapshots[i].EffectiveLoad()
		if load > maxLoad {
			maxLoad = load
			target = snapshots[i]
		}
	}

	return NewRoutingDecision(target.ID, fmt.Sprintf("always-busiest (load=%d)", maxLoad))
}

// NewRoutingPolicy creates a routing policy by name.
// Valid names are defined in validRoutingPolicies (bundle.go).
// Empty string defaults to round-robin.
// For weighted scoring, scorerConfigs configures the scorer pipeline.
// If scorerConfigs is nil/empty for "weighted", DefaultScorerConfigs() is used.
// Non-weighted policies ignore scorerConfigs.
// The rng parameter enables random tie-breaking for least-loaded and weighted policies;
// nil preserves positional tie-breaking. Ignored by round-robin and always-busiest.
// Panics on unrecognized names.
func NewRoutingPolicy(name string, scorerConfigs []ScorerConfig, blockSize int64, rng *rand.Rand) RoutingPolicy {
	return newRoutingPolicyInternal(name, scorerConfigs, blockSize, rng, nil)
}

// NewRoutingPolicyWithCache is like NewRoutingPolicy but enables the precise-prefix-cache
// and no-hit-lru scorers. cacheFn maps instance ID to a function returning the count of
// consecutive cached prefix blocks for given tokens; pass nil to disable those scorers
// (equivalent to calling NewRoutingPolicy).
func NewRoutingPolicyWithCache(name string, scorerConfigs []ScorerConfig, blockSize int64, rng *rand.Rand, cacheFn map[string]func([]int) int) RoutingPolicy {
	return newRoutingPolicyInternal(name, scorerConfigs, blockSize, rng, cacheQueryFn(cacheFn))
}

// newRoutingPolicyInternal creates a routing policy, shared by both public constructors.
func newRoutingPolicyInternal(name string, scorerConfigs []ScorerConfig, blockSize int64, rng *rand.Rand, cacheFn cacheQueryFn) RoutingPolicy {
	if !IsValidRoutingPolicy(name) {
		panic(fmt.Sprintf("unknown routing policy %q", name))
	}
	switch name {
	case "", "round-robin":
		return &RoundRobin{}
	case "least-loaded":
		return &LeastLoaded{rng: rng}
	case "weighted":
		if len(scorerConfigs) == 0 {
			scorerConfigs = DefaultScorerConfigs()
		}
		scorers := make([]scorerFunc, len(scorerConfigs))
		var observers []observerFunc
		for i, cfg := range scorerConfigs {
			scorer, obs := newScorerWithObserver(cfg.Name, int(blockSize), cacheFn)
			scorers[i] = scorer
			if obs != nil {
				observers = append(observers, obs)
			}
		}
		weights := normalizeScorerWeights(scorerConfigs)
		// EVOLVE-BLOCK: pass cacheFn to WeightedScoring for adaptive prefix queries
		return &WeightedScoring{scorers: scorers, weights: weights, observers: observers, rng: rng, cacheFn: cacheFn}
	case "always-busiest":
		return &AlwaysBusiest{}
	default:
		panic(fmt.Sprintf("unhandled routing policy %q", name))
	}
}
