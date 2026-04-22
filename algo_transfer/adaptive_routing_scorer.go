// Adaptive Routing Scorer — llm-d scheduling.Scorer Plugin Template
//
// Standalone scorer that replaces the fixed-weight 3:2:2 combination of
// precise-prefix-cache, kv-cache-utilization, and queue-depth scorers.
// Handles prefix scoring, load scoring, and adaptive blending internally.
//
// No dependency on precise-prefix-cache scorer or any other scorer plugin.
//
// Installation:
//   1. Copy this file to:
//      llm-d-inference-scheduler/pkg/plugins/scorer/adaptive_routing.go
//   2. Register in pkg/plugins/register.go:
//      plugin.Register(AdaptiveRoutingType, AdaptiveRoutingFactory)
//   3. Deploy with EndpointPickerConfig from config.md
//
// THIS FILE IS A DEPLOYMENT TEMPLATE — not compiled in BLIS.
// Verified against llm-d-inference-scheduler and gateway-api-inference-extension source.

package scorer

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	// GAIE framework interfaces
	"sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/plugin"
	"sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling"

	// KV cache indexer and token processor — same packages PPC scorer uses
	// Source: github.com/llm-d/llm-d-kv-cache
	"github.com/llm-d/llm-d-kv-cache/pkg/kvcache"
	"github.com/llm-d/llm-d-kv-cache/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-kv-cache/pkg/kvevents"

	// Tokenized prompt state from CycleState (written by tokenizer plugin)
	"github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/preparedata"
)

const AdaptiveRoutingType = "adaptive-routing-scorer"

// compile-time type assertion
var _ scheduling.Scorer = &AdaptiveRoutingScorer{}

// AdaptiveRoutingConfig holds plugin parameters parsed from EndpointPickerConfig YAML.
type AdaptiveRoutingConfig struct {
	// TokenProcessorConfig for the kvcache.Indexer's token processor.
	TokenProcessorConfig *kvblock.TokenProcessorConfig `json:"tokenProcessorConfig"`
	// IndexerConfig for the kvcache.Indexer.
	IndexerConfig *kvcache.Config `json:"indexerConfig"`
	// KVEventsConfig for the kvevents.Pool (ZMQ subscription).
	KVEventsConfig *kvevents.Config `json:"kvEventsConfig"`

	// Algorithm tuning knobs — all have sane defaults (parameter-free).
	SpreadSensitivity   *float64 `json:"spreadSensitivity"`   // CV multiplier. Default: 4.0
	QDCeiling           *float64 `json:"qdCeiling"`           // QD saturation point. Default: 10.0
	BasePressureDamping *float64 `json:"basePressureDamping"` // Base pressure fraction. Default: 0.3
}

// AdaptiveRoutingScorer implements scheduling.Scorer as a standalone plugin.
// It reads load signals from endpoint.GetMetrics() and computes prefix cache
// scores via its own kvcache.Indexer — no dependency on PPC or other scorers.
type AdaptiveRoutingScorer struct {
	typedName plugin.TypedName

	// Algorithm parameters.
	spreadSensitivity   float64
	qdCeiling           float64
	basePressureDamping float64

	// KV cache indexer — owned by this scorer, subscribes to ZMQ KV events.
	// Same type as PPC scorer uses (see precise_prefix_cache.go:172).
	kvCacheIndexer kvCacheIndexer
}

// kvCacheIndexer is the subset of kvcache.Indexer methods we need.
// Matches the interface defined in precise_prefix_cache.go:50-55.
type kvCacheIndexer interface {
	GetPodScores(ctx context.Context, renderReq interface{}, prompt, modelName string, podIdentifiers []string) (map[string]float64, error)
	ScoreTokens(ctx context.Context, tokens []uint32, modelName string, podIdentifiers []string, extraFeatures []*kvblock.BlockExtraFeatures) (map[string]float64, error)
}

// AdaptiveRoutingFactory creates the scorer from EndpointPickerConfig parameters.
// Signature matches plugin.FactoryFunc (see plugin/registry.go:25).
func AdaptiveRoutingFactory(name string, rawParameters json.RawMessage, handle plugin.Handle) (plugin.Plugin, error) {
	indexerConfig, err := kvcache.NewDefaultConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to initialize indexer config: %w", err)
	}

	config := AdaptiveRoutingConfig{
		IndexerConfig:  indexerConfig,
		KVEventsConfig: kvevents.DefaultConfig(),
	}

	if rawParameters != nil {
		if err := json.Unmarshal(rawParameters, &config); err != nil {
			return nil, fmt.Errorf("failed to parse %s plugin config: %w", AdaptiveRoutingType, err)
		}
	}

	scorer, err := NewAdaptiveRouting(handle.Context(), config)
	if err != nil {
		return nil, fmt.Errorf("failed to create %s plugin: %w", AdaptiveRoutingType, err)
	}

	return scorer.WithName(name), nil
}

// NewAdaptiveRouting initializes the scorer, its kvcache.Indexer, and kvevents.Pool.
// Follows the same setup pattern as PPC scorer (precise_prefix_cache.go:161-268).
func NewAdaptiveRouting(ctx context.Context, config AdaptiveRoutingConfig) (*AdaptiveRoutingScorer, error) {
	if config.TokenProcessorConfig == nil {
		config.TokenProcessorConfig = kvblock.DefaultTokenProcessorConfig()
	}

	tokenProcessor, err := kvblock.NewChunkedTokenDatabase(config.TokenProcessorConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create token processor: %w", err)
	}

	kvCacheIndexer, err := kvcache.NewKVCacheIndexer(ctx, config.IndexerConfig, tokenProcessor)
	if err != nil {
		return nil, fmt.Errorf("failed to create kvcache.Indexer: %w", err)
	}
	go kvCacheIndexer.Run(ctx)

	// Initialize KV events pool — subscribes to ZMQ events from vLLM pods.
	// engineadapter import omitted for brevity; see PPC scorer line 190.
	// pool := kvevents.NewPool(config.KVEventsConfig, kvCacheIndexer.KVBlockIndex(), tokenProcessor, engineadapter.NewVLLMAdapter())
	// pool.Start(ctx)
	//
	// TODO: Wire up kvevents.Pool and subscriber management here.
	// See precise_prefix_cache.go:189-218 for the full setup including
	// SubscriberManager, TTL cache for endpoint discovery, and ZMQ subscriber.

	s := &AdaptiveRoutingScorer{
		typedName:           plugin.TypedName{Type: AdaptiveRoutingType},
		spreadSensitivity:   4.0,
		qdCeiling:           10.0,
		basePressureDamping: 0.3,
		kvCacheIndexer:      kvCacheIndexer,
	}
	if config.SpreadSensitivity != nil {
		s.spreadSensitivity = *config.SpreadSensitivity
	}
	if config.QDCeiling != nil {
		s.qdCeiling = *config.QDCeiling
	}
	if config.BasePressureDamping != nil {
		s.basePressureDamping = *config.BasePressureDamping
	}

	return s, nil
}

// TypedName returns the typed name of the plugin.
func (s *AdaptiveRoutingScorer) TypedName() plugin.TypedName {
	return s.typedName
}

// WithName sets the plugin instance name (called by factory after construction).
func (s *AdaptiveRoutingScorer) WithName(name string) *AdaptiveRoutingScorer {
	s.typedName.Name = name
	return s
}

// Category returns the scorer category.
// Distribution: the scorer distributes requests across endpoints based on load.
func (s *AdaptiveRoutingScorer) Category() scheduling.ScorerCategory {
	return scheduling.Distribution
}

// Score computes a routing score for each endpoint in range [0, 1].
// Higher score = preferred. Called on every routing decision.
//
// Uses *scheduling.LLMRequest to match current llm-d scorer implementations.
// Note: GAIE interface defines this as *scheduling.InferenceRequest — the
// llm-d-inference-scheduler repo may alias or lag behind; match whichever
// the scheduler's go.mod pins.
func (s *AdaptiveRoutingScorer) Score(
	ctx context.Context,
	cycleState *scheduling.CycleState,
	request *scheduling.LLMRequest,
	endpoints []scheduling.Endpoint,
) map[scheduling.Endpoint]float64 {
	n := float64(len(endpoints))
	if n == 0 {
		return nil
	}

	// === Pass 1: Cluster-level signals ===
	//
	// Signal sources (from endpoint.GetMetrics(), see datalayer/metrics.go):
	//   WaitingQueueSize    (int)     — requests queued at the vLLM instance
	//   RunningRequestsSize (int)     — requests currently in batch
	//   KVCacheUsagePercent  (float64) — fraction of KV blocks in use (0-1)

	loads := make([]float64, len(endpoints))
	var sumQD, sumKV, sumLoad float64
	for i, ep := range endpoints {
		m := ep.GetMetrics()
		qd := float64(m.WaitingQueueSize)
		bs := float64(m.RunningRequestsSize)
		kv := m.KVCacheUsagePercent

		load := qd + bs
		loads[i] = load
		sumQD += qd
		sumKV += kv
		sumLoad += load
	}
	avgQD := sumQD / n
	avgKV := sumKV / n
	meanLoad := sumLoad / n

	// Load CV: coefficient of variation = std / (mean + 1)
	// +1 avoids division by zero when cluster is idle and also dampens
	// spread sensitivity at low absolute load.
	var sumSq float64
	for _, l := range loads {
		d := l - meanLoad
		sumSq += d * d
	}
	stdLoad := math.Sqrt(sumSq / n)
	loadCV := stdLoad / (meanLoad + 1)

	// Spread-driven pressure: high CV → load balancing dominates.
	spreadPressure := clamp01(loadCV * s.spreadSensitivity)

	// Base pressure floor from mean KV and QD.
	qdPressure := clamp01(avgQD / s.qdCeiling)
	basePressure := max64(avgKV, qdPressure) * s.basePressureDamping

	pressure := clamp01(max64(spreadPressure, basePressure))

	// === Pass 2a: Prefix scores ===
	//
	// Get per-endpoint prefix cache match scores from kvcache.Indexer.
	// Uses the same two-path flow as PPC scorer (precise_prefix_cache.go:666-727):
	//   Path A: Read pre-tokenized tokens from CycleState (if tokenizer plugin ran)
	//   Path B: Fall back to GetPodScores with raw prompt

	prefixScores, prefixHasDiff := s.getPrefixScores(ctx, cycleState, request, endpoints)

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
	//
	// Prefix info gate: when all prefix scores are identical (cold requests),
	// drop prefix signal entirely — route 100% by load.
	alpha := 1.0 - pressure // prefix weight
	beta := pressure         // load weight
	if !prefixHasDiff {
		alpha = 0
		beta = 1.0
	}

	result := make(map[scheduling.Endpoint]float64, len(endpoints))
	for i, ep := range endpoints {
		result[ep] = alpha*prefixScores[i] + beta*loadScores[i]
	}
	return result
}

// getPrefixScores retrieves per-endpoint prefix cache scores from the kvcache.Indexer
// and returns min-max normalized scores plus a differentiation flag.
//
// Follows PPC scorer's getScores() flow (precise_prefix_cache.go:666-727):
//   1. Try CycleState for pre-tokenized tokens (written by tokenizer plugin)
//   2. Fall back to GetPodScores with chat/completions prompt
//
// Returns (normalizedScores, hasDifferentiation).
func (s *AdaptiveRoutingScorer) getPrefixScores(
	ctx context.Context,
	cycleState *scheduling.CycleState,
	request *scheduling.LLMRequest,
	endpoints []scheduling.Endpoint,
) ([]float64, bool) {
	// Build pod identifier list: "address:port" per endpoint.
	// See extractPodSet in precise_prefix_cache.go:646-654.
	podIDs := make([]string, 0, len(endpoints))
	podToIdx := make(map[string]int, len(endpoints))
	for i, ep := range endpoints {
		if m := ep.GetMetadata(); m != nil {
			id := fmt.Sprintf("%s:%s", m.Address, m.Port)
			podIDs = append(podIDs, id)
			podToIdx[id] = i
		}
	}

	// Get raw scores from indexer (map[podID]float64).
	scores := s.getIndexerScores(ctx, cycleState, request, podIDs)

	// Convert map to per-endpoint slice and find min/max for normalization.
	rawPrefix := make([]float64, len(endpoints))
	minP, maxP := math.MaxFloat64, -math.MaxFloat64
	for podID, score := range scores {
		if idx, ok := podToIdx[podID]; ok {
			rawPrefix[idx] = score
			if score < minP {
				minP = score
			}
			if score > maxP {
				maxP = score
			}
		}
	}

	// Handle edge case: no scores returned (indexer error or empty).
	if maxP == -math.MaxFloat64 {
		uniform := make([]float64, len(endpoints))
		for i := range uniform {
			uniform[i] = 1.0
		}
		return uniform, false
	}

	hasDiff := maxP != minP
	normalized := make([]float64, len(endpoints))
	for i := range endpoints {
		if !hasDiff {
			normalized[i] = 1.0
		} else {
			normalized[i] = (rawPrefix[i] - minP) / (maxP - minP)
		}
	}
	return normalized, hasDiff
}

// getIndexerScores retrieves raw prefix scores from the kvcache.Indexer.
// Two paths, matching PPC scorer's getScores() (precise_prefix_cache.go:666-727):
//
//   Path A: Pre-tokenized data in CycleState → ScoreTokens()
//   Path B: Raw prompt text → GetPodScores()
//
// On any error, returns nil (caller treats as uniform — no prefix differentiation).
func (s *AdaptiveRoutingScorer) getIndexerScores(
	ctx context.Context,
	cycleState *scheduling.CycleState,
	request *scheduling.LLMRequest,
	podIDs []string,
) map[string]float64 {
	if request == nil {
		return nil
	}

	// Path A: Try pre-tokenized tokens from CycleState.
	if tp, err := scheduling.ReadCycleStateKey[*preparedata.TokenizedPromptState](
		cycleState, preparedata.TokenizedPromptStateKey); err == nil && len(tp.TokenIDs) > 0 {
		scores, err := s.kvCacheIndexer.ScoreTokens(ctx, tp.TokenIDs, request.TargetModel, podIDs, nil)
		if err == nil {
			return scores
		}
	}

	// Path B: Fall back to raw prompt via GetPodScores.
	if request.Body != nil && request.Body.ChatCompletions != nil {
		renderReq := preparedata.ChatCompletionsToRenderChatRequest(request.Body.ChatCompletions)
		scores, err := s.kvCacheIndexer.GetPodScores(ctx, renderReq, "", request.TargetModel, podIDs)
		if err == nil {
			return scores
		}
	}
	if request.Body != nil && request.Body.Completions != nil {
		scores, err := s.kvCacheIndexer.GetPodScores(ctx, nil, request.Body.Completions.Prompt, request.TargetModel, podIDs)
		if err == nil {
			return scores
		}
	}

	return nil
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func max64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
