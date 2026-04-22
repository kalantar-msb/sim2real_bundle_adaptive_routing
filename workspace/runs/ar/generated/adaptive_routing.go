package scorer

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/llm-d/llm-d-kv-cache/pkg/kvcache"
	"github.com/llm-d/llm-d-kv-cache/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-kv-cache/pkg/kvevents"
	"github.com/llm-d/llm-d-kv-cache/pkg/kvevents/engineadapter"
	"sigs.k8s.io/controller-runtime/pkg/log"
	logutil "sigs.k8s.io/gateway-api-inference-extension/pkg/common/observability/logging"
	"sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/plugin"
	"sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling"

	"github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/preparedata"
)

const (
	AdaptiveRoutingType = "adaptive-routing-scorer"

	defaultSpreadSensitivity   = 4.0
	defaultQDCeiling           = 10.0
	defaultBasePressureDamping = 0.3
)

var _ scheduling.Scorer = &AdaptiveRoutingScorer{}

// AdaptiveRoutingConfig holds plugin parameters parsed from EndpointPickerConfig YAML.
type AdaptiveRoutingConfig struct {
	TokenProcessorConfig *kvblock.TokenProcessorConfig `json:"tokenProcessorConfig"`
	IndexerConfig        *kvcache.Config               `json:"indexerConfig"`
	KVEventsConfig       *kvevents.Config              `json:"kvEventsConfig"`

	SpreadSensitivity   *float64 `json:"spreadSensitivity"`
	QDCeiling           *float64 `json:"qdCeiling"`
	BasePressureDamping *float64 `json:"basePressureDamping"`
}

// AdaptiveRoutingScorer replaces the fixed-weight 3:2:2 combination of
// precise-prefix-cache, kv-cache-utilization, and queue-depth scorers with
// a spread-driven adaptive blend.
type AdaptiveRoutingScorer struct {
	typedName plugin.TypedName

	spreadSensitivity   float64
	qdCeiling           float64
	basePressureDamping float64

	kvCacheIndexer     kvCacheIndexer
	subscribersManager *kvevents.SubscriberManager
	kvEventsConfig     *kvevents.Config
}

// AdaptiveRoutingFactory creates the scorer from EndpointPickerConfig parameters.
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

	logger := log.Log.WithName(AdaptiveRoutingType)
	logger.V(logutil.TRACE).Info("Created adaptive routing scorer",
		"spreadSensitivity", scorer.spreadSensitivity,
		"qdCeiling", scorer.qdCeiling,
		"basePressureDamping", scorer.basePressureDamping,
	)

	return scorer.WithName(name), nil
}

// NewAdaptiveRouting initializes the scorer, its kvcache.Indexer, and kvevents.Pool.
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

	pool := kvevents.NewPool(config.KVEventsConfig, kvCacheIndexer.KVBlockIndex(), tokenProcessor, engineadapter.NewVLLMAdapter())
	pool.Start(ctx)

	subscribersManager := kvevents.NewSubscriberManager(pool)
	if config.KVEventsConfig.ZMQEndpoint != "" {
		if err := subscribersManager.EnsureSubscriber(ctx, "local-subscriber",
			config.KVEventsConfig.ZMQEndpoint, config.KVEventsConfig.TopicFilter, false); err != nil {
			return nil, fmt.Errorf("failed to create local subscriber for global socket mode: %w", err)
		}
	}

	s := &AdaptiveRoutingScorer{
		typedName:           plugin.TypedName{Type: AdaptiveRoutingType},
		spreadSensitivity:   defaultSpreadSensitivity,
		qdCeiling:           defaultQDCeiling,
		basePressureDamping: defaultBasePressureDamping,
		kvCacheIndexer:      kvCacheIndexer,
		subscribersManager:  subscribersManager,
		kvEventsConfig:      config.KVEventsConfig,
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

func (s *AdaptiveRoutingScorer) TypedName() plugin.TypedName { return s.typedName }

func (s *AdaptiveRoutingScorer) WithName(name string) *AdaptiveRoutingScorer {
	s.typedName.Name = name
	return s
}

func (s *AdaptiveRoutingScorer) Category() scheduling.ScorerCategory {
	return scheduling.Balance
}

// Score computes a routing score for each endpoint in [0, 1].
func (s *AdaptiveRoutingScorer) Score(
	ctx context.Context,
	cycleState *scheduling.CycleState,
	request *scheduling.LLMRequest,
	endpoints []scheduling.Endpoint,
) map[scheduling.Endpoint]float64 {
	logger := log.FromContext(ctx).WithName(s.typedName.String())
	traceLogger := logger.V(logutil.TRACE)

	n := float64(len(endpoints))
	if n == 0 {
		traceLogger.Info("No endpoints to score")
		return nil
	}

	if request == nil {
		traceLogger.Info("Request is nil, skipping scoring")
		return nil
	}

	// Pass 1: Cluster-level signals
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

	var sumSq float64
	for _, l := range loads {
		d := l - meanLoad
		sumSq += d * d
	}
	stdLoad := math.Sqrt(sumSq / n)
	loadCV := stdLoad / (meanLoad + 1)

	spreadPressure := arClamp01(loadCV * s.spreadSensitivity)

	qdPressure := arClamp01(avgQD / s.qdCeiling)
	basePressure := arMax64(avgKV, qdPressure) * s.basePressureDamping

	pressure := arClamp01(arMax64(spreadPressure, basePressure))

	traceLogger.Info("Computed cluster signals",
		"requestID", request.RequestId,
		"loadCV", loadCV,
		"spreadPressure", spreadPressure,
		"basePressure", basePressure,
		"pressure", pressure,
		"avgQD", avgQD,
		"avgKV", avgKV,
	)

	// Pass 2a: Prefix scores
	prefixScores, prefixHasDiff := s.getPrefixScores(ctx, cycleState, request, endpoints)

	// Pass 2b: Load scores (inverted min-max)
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

	// Pass 3: Adaptive blend
	alpha := 1.0 - pressure
	beta := pressure
	if !prefixHasDiff {
		alpha = 0
		beta = 1.0
	}

	traceLogger.Info("Blending scores",
		"requestID", request.RequestId,
		"alpha", alpha,
		"beta", beta,
		"prefixHasDiff", prefixHasDiff,
	)

	result := make(map[scheduling.Endpoint]float64, len(endpoints))
	for i, ep := range endpoints {
		result[ep] = alpha*prefixScores[i] + beta*loadScores[i]
	}
	return result
}

func (s *AdaptiveRoutingScorer) getPrefixScores(
	ctx context.Context,
	cycleState *scheduling.CycleState,
	request *scheduling.LLMRequest,
	endpoints []scheduling.Endpoint,
) ([]float64, bool) {
	podIDs := make([]string, 0, len(endpoints))
	podToIdx := make(map[string]int, len(endpoints))
	for i, ep := range endpoints {
		if m := ep.GetMetadata(); m != nil {
			id := fmt.Sprintf("%s:%s", m.Address, m.Port)
			podIDs = append(podIDs, id)
			podToIdx[id] = i
		}
	}

	scores := s.getIndexerScores(ctx, cycleState, request, podIDs)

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

func (s *AdaptiveRoutingScorer) getIndexerScores(
	ctx context.Context,
	cycleState *scheduling.CycleState,
	request *scheduling.LLMRequest,
	podIDs []string,
) map[string]float64 {
	if request == nil {
		return nil
	}

	if cycleState != nil {
		if tp, err := scheduling.ReadCycleStateKey[*preparedata.TokenizedPromptState](
			cycleState, preparedata.TokenizedPromptStateKey); err == nil && len(tp.TokenIDs) > 0 {
			scores, err := s.kvCacheIndexer.ScoreTokens(ctx, tp.TokenIDs, request.TargetModel, podIDs, nil)
			if err == nil {
				return scores
			}
		}
	}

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

// NewAdaptiveRoutingScorerForTest creates a scorer without a kvcache.Indexer for unit tests.
func NewAdaptiveRoutingScorerForTest(spreadSensitivity, qdCeiling, basePressureDamping float64, indexer kvCacheIndexer) *AdaptiveRoutingScorer {
	return &AdaptiveRoutingScorer{
		typedName:           plugin.TypedName{Type: AdaptiveRoutingType},
		spreadSensitivity:   spreadSensitivity,
		qdCeiling:           qdCeiling,
		basePressureDamping: basePressureDamping,
		kvCacheIndexer:      indexer,
	}
}

func arClamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func arMax64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
