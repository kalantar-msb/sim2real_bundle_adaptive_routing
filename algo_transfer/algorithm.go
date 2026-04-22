// Spread-Driven Adaptive Routing Algorithm
//
// Core algorithm extracted from BLIS simulation for transfer to llm-d.
// No BLIS dependencies — pure Go with standard library only.
//
// The algorithm adaptively blends prefix-cache affinity with load balancing
// based on how unevenly load is distributed across endpoints.

package adaptiverouting

import "math"

// EndpointSignals holds the per-endpoint signals needed for routing.
type EndpointSignals struct {
	QueueDepth   float64 // WaitingQueueSize in llm-d
	BatchSize    float64 // RunningQueueSize in llm-d
	KVUtilization float64 // KVCacheUsagePercent in llm-d (0-1)
	PrefixScore  float64 // Normalized prefix cache match score (0-1, from kvcache.Indexer)
}

// EffectiveLoad returns QueueDepth + BatchSize.
func (s EndpointSignals) EffectiveLoad() float64 {
	return s.QueueDepth + s.BatchSize
}

// Config holds tuning knobs. All have sane defaults.
type Config struct {
	SpreadSensitivity   float64 // CV multiplier; CV of 0.25 → full load-balancing. Default: 4.0
	QDCeiling           float64 // QD at which base pressure saturates. Default: 10.0
	BasePressureDamping float64 // Fraction of base pressure to apply. Default: 0.3
}

// DefaultConfig returns the parameter-free defaults.
func DefaultConfig() Config {
	return Config{
		SpreadSensitivity:   4.0,
		QDCeiling:           10.0,
		BasePressureDamping: 0.3,
	}
}

// Score computes a routing score for each endpoint.
// Higher score = preferred endpoint. Returns scores indexed by endpoint position.
func Score(endpoints []EndpointSignals, cfg Config) []float64 {
	n := float64(len(endpoints))
	if n == 0 {
		return nil
	}

	// === Pass 1: Cluster-level signals ===
	var sumQD, sumKV, sumLoad float64
	loads := make([]float64, len(endpoints))
	for i, ep := range endpoints {
		load := ep.EffectiveLoad()
		loads[i] = load
		sumQD += ep.QueueDepth
		sumKV += ep.KVUtilization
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
	spreadPressure := loadCV * cfg.SpreadSensitivity
	if spreadPressure > 1 {
		spreadPressure = 1
	}

	// Base pressure floor from mean KV and QD.
	qdPressure := avgQD / cfg.QDCeiling
	if qdPressure > 1 {
		qdPressure = 1
	}
	basePressure := avgKV
	if qdPressure > basePressure {
		basePressure = qdPressure
	}
	basePressure *= cfg.BasePressureDamping

	pressure := spreadPressure
	if basePressure > pressure {
		pressure = basePressure
	}
	if pressure > 1 {
		pressure = 1
	}

	// === Pass 2a: Prefix scores — check for differentiation ===
	minPrefix, maxPrefix := endpoints[0].PrefixScore, endpoints[0].PrefixScore
	for _, ep := range endpoints[1:] {
		if ep.PrefixScore < minPrefix {
			minPrefix = ep.PrefixScore
		}
		if ep.PrefixScore > maxPrefix {
			maxPrefix = ep.PrefixScore
		}
	}
	prefixHasDiff := maxPrefix != minPrefix

	prefixScores := make([]float64, len(endpoints))
	for i, ep := range endpoints {
		if !prefixHasDiff {
			prefixScores[i] = 1.0
		} else {
			prefixScores[i] = (ep.PrefixScore - minPrefix) / (maxPrefix - minPrefix)
		}
	}

	// === Pass 2b: Load scores (inverted min-max — lower load = higher score) ===
	minLoad, maxLoad := loads[0], loads[0]
	for _, l := range loads[1:] {
		if l < minLoad {
			minLoad = l
		}
		if l > maxLoad {
			maxLoad = l
		}
	}
	loadScores := make([]float64, len(endpoints))
	for i := range endpoints {
		if maxLoad == minLoad {
			loadScores[i] = 1.0
		} else {
			loadScores[i] = (maxLoad - loads[i]) / (maxLoad - minLoad)
		}
	}

	// === Pass 3: Adaptive blend ===
	// Prefix info gate: when all prefix scores are equal, drop prefix signal entirely.
	alpha := 1.0 - pressure // prefix weight
	beta := pressure         // load weight
	if !prefixHasDiff {
		alpha = 0
		beta = 1.0
	}

	scores := make([]float64, len(endpoints))
	for i := range endpoints {
		scores[i] = alpha*prefixScores[i] + beta*loadScores[i]
	}

	return scores
}
