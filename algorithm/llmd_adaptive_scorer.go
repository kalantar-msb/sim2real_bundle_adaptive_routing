// DEPRECATED: This file is superseded by algo_transfer/adaptive_routing_scorer.go.
// It used a CycleState-dependent design (reads prefix scores from PPC scorer).
// The current design in algo_transfer/ is standalone — owns its own kvcache.Indexer.
//
// Kept for historical reference only. Do NOT use for llm-d implementation.
//
// EVOLVE-BLOCK START — llm-d Adaptive Routing Scorer (GAIE Plugin)
//
// Implements scheduling.Scorer from the GAIE framework.
// Replaces the fixed-weight weighted-sum of prefix-cache + queue-depth + kv-util
// with a single adaptive scorer that dynamically blends prefix affinity with
// load balancing based on cluster load imbalance (coefficient of variation).
//
// Register in pkg/plugins/register.go:
//   plugin.Register(AdaptiveRoutingType, AdaptiveRoutingFactory)
//
// Configure in EndpointPickerConfig YAML:
//   schedulingProfiles:
//   - name: default
//     plugins:
//     - pluginRef: decode-filter
//     - pluginRef: adaptive-routing-scorer
//       weight: 1.0
//     - pluginRef: max-score-picker
//
// EVOLVE-BLOCK END
package algorithm

// ---------------------------------------------------------------------------
// Below is pseudocode / template Go showing the exact structure.
// Real imports would be:
//
//   import (
//       "context"
//       "encoding/json"
//       "fmt"
//       "math"
//
//       "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/plugin"
//       "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling"
//   )
//
// ---------------------------------------------------------------------------

// AdaptiveRoutingType is the type-name for plugin.Register().
const AdaptiveRoutingType = "adaptive-routing-scorer"

// AdaptiveRoutingConfig holds optional tuning knobs.
// All have sane defaults — the algorithm is parameter-free out of the box.
//
// JSON parameters in EndpointPickerConfig YAML:
//   {
//     "spreadSensitivity": 4.0,  // CV multiplier (default: 4.0)
//     "qdCeiling": 10.0,         // QD at which base pressure saturates (default: 10.0)
//     "basePressureDamping": 0.3 // Fraction of base pressure to apply (default: 0.3)
//   }
type AdaptiveRoutingConfig struct {
	SpreadSensitivity   float64 `json:"spreadSensitivity"`
	QDCeiling           float64 `json:"qdCeiling"`
	BasePressureDamping float64 `json:"basePressureDamping"`
}

// ---------------------------------------------------------------------------
// Production Score() method — template for llm-d Scorer implementation
// ---------------------------------------------------------------------------
//
// func (s *AdaptiveRoutingScorer) Score(
//     ctx context.Context,
//     cycleState *scheduling.CycleState,
//     request *scheduling.LLMRequest,
//     endpoints []scheduling.Endpoint,
// ) map[scheduling.Endpoint]float64 {
//
//     n := float64(len(endpoints))
//     if n == 0 {
//         return nil
//     }
//
//     // === Pass 1: Cluster-level signals ===
//     //
//     // Collect per-endpoint effective load and cluster statistics.
//     //
//     // Signal sources (code proofs from llm-d source):
//     //   WaitingQueueSize  → load_aware.go:87   endpoint.GetMetrics().WaitingQueueSize
//     //   RunningQueueSize  → (same Metrics struct, exposed but not yet used by scorers)
//     //   KVCacheUsagePercent → (same Metrics struct, 0-1 range despite field name)
//     //   PendingRequests   → active_request.go tracks this via PreRequest/ResponseBody hooks
//     //
//     loads := make([]float64, len(endpoints))
//     var sumQD, sumKV, sumLoad float64
//     for i, ep := range endpoints {
//         m := ep.GetMetrics()
//         qd := float64(m.WaitingQueueSize)
//         bs := float64(m.RunningQueueSize)
//         kv := m.KVCacheUsagePercent
//
//         // InFlightRequests: read from active-request scorer's state or
//         // use PendingRequests if available. For v1, WaitingQueueSize +
//         // RunningQueueSize is a sufficient proxy.
//         load := qd + bs
//         loads[i] = load
//         sumQD += qd
//         sumKV += kv
//         sumLoad += load
//     }
//     avgQD := sumQD / n
//     avgKV := sumKV / n
//     meanLoad := sumLoad / n
//
//     // Load CV: coefficient of variation = std / (mean + 1)
//     var sumSq float64
//     for _, l := range loads {
//         d := l - meanLoad
//         sumSq += d * d
//     }
//     stdLoad := math.Sqrt(sumSq / n)
//     loadCV := stdLoad / (meanLoad + 1)
//
//     // Spread-driven pressure
//     spreadPressure := loadCV * s.spreadSensitivity
//     if spreadPressure > 1 { spreadPressure = 1 }
//
//     // Base pressure floor
//     qdPressure := avgQD / s.qdCeiling
//     if qdPressure > 1 { qdPressure = 1 }
//     basePressure := avgKV
//     if qdPressure > basePressure { basePressure = qdPressure }
//     basePressure *= s.basePressureDamping
//
//     pressure := spreadPressure
//     if basePressure > pressure { pressure = basePressure }
//     if pressure > 1 { pressure = 1 }
//
//     // === Pass 2a: Prefix scores ===
//     //
//     // Read from CycleState written by precise-prefix-cache scorer.
//     // If PPC scorer ran first, its min-max normalized scores are available.
//     // If not available, skip prefix entirely (pure load routing).
//     //
//     // Alternative: query PPC scorer's PluginState directly via stateKey.
//     //
//     prefixScores := make(map[scheduling.Endpoint]float64, len(endpoints))
//     prefixHasDiff := false
//     // ... read from cycleState or compute via KV cache index ...
//     // For each endpoint: prefixScores[ep] = normalizedCacheHitCount
//
//     // === Pass 2b: Load scores (inverted min-max) ===
//     minLoad, maxLoad := loads[0], loads[0]
//     for _, l := range loads[1:] {
//         if l < minLoad { minLoad = l }
//         if l > maxLoad { maxLoad = l }
//     }
//     loadScores := make(map[scheduling.Endpoint]float64, len(endpoints))
//     for i, ep := range endpoints {
//         if maxLoad == minLoad {
//             loadScores[ep] = 1.0
//         } else {
//             loadScores[ep] = (maxLoad - loads[i]) / (maxLoad - minLoad)
//         }
//     }
//
//     // === Pass 3: Adaptive blend ===
//     alpha := 1.0 - pressure  // prefix weight
//     beta := pressure          // load weight
//     if !prefixHasDiff {
//         alpha = 0
//         beta = 1.0
//     }
//
//     result := make(map[scheduling.Endpoint]float64, len(endpoints))
//     for _, ep := range endpoints {
//         result[ep] = alpha*prefixScores[ep] + beta*loadScores[ep]
//     }
//
//     return result
// }
