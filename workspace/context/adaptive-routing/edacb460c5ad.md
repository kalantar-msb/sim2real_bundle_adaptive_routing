# Translation Context
Scenario: adaptive-routing | inference-sim@b05ce8f | llm-d-inference-scheduler@2d2799f

## Signal Mapping

| BLIS Signal | llm-d Source | Notes |
|---|---|---|
| `QueueDepth` | `endpoint.GetMetrics().WaitingQueueSize` (int) | Requests waiting in per-instance queue |
| `BatchSize` | `endpoint.GetMetrics().RunningRequestsSize` (int) | Requests currently in batch |
| `KVUtilization` | `endpoint.GetMetrics().KVCacheUsagePercent` (float64, 0–1) | Fraction of KV blocks in use |
| `InFlightRequests` | **dropped** | Production EPP dispatches sequentially — no concurrent in-flight decisions |
| `EffectiveLoad` | `WaitingQueueSize + RunningRequestsSize` | QD + BS |
| Prefix cache score | `kvcache.Indexer.ScoreTokens()` or `GetPodScores()` | Internal to scorer — same packages as PPC scorer |

---

## Production Interfaces

### Scorer Interface (GAIE v1.4.0, `sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling`)

```go
// ScorerCategory marks preference type.
type ScorerCategory string
const (
    Affinity     ScorerCategory = "Affinity"     // locality preference
    Distribution ScorerCategory = "Distribution" // spread preference
    Balance      ScorerCategory = "Balance"      // balanced
)

// Scorer defines the interface for scoring a list of pods based on context.
// Scores must be in [0,1]; values outside that range are clamped.
type Scorer interface {
    plugin.Plugin
    Category() ScorerCategory
    Score(ctx context.Context, cycleState *CycleState, request *LLMRequest, pods []Endpoint) map[Endpoint]float64
}
```

### LLMRequest (v1.4.0)

```go
type LLMRequest struct {
    RequestId   string
    TargetModel string
    Body        *LLMRequestBody
    Headers     map[string]string
    Objectives  RequestObjectives
}

type LLMRequestBody struct {
    Completions     *CompletionsRequest     `json:"completions,omitempty"`
    ChatCompletions *ChatCompletionsRequest `json:"chat_completions,omitempty"`
    Responses       *ResponsesRequest       `json:"responses,omitempty"`
    Conversations   *ConversationsRequest   `json:"conversations,omitempty"`
}
```

### Endpoint Interface

```go
type Endpoint interface {
    plugin.Plugin
    GetMetadata() *fwkdl.EndpointMetadata
    GetMetrics() *fwkdl.Metrics
    String() string
    Get(string) (fwkdl.Cloneable, bool)
    Put(string, fwkdl.Cloneable)
    Keys() []string
    Clone() fwkdl.AttributeMap
}
```

### Metrics Struct (`sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/datalayer`)

```go
type Metrics struct {
    // ... other fields ...
    RunningRequestsSize     int     // requests currently in batch
    WaitingQueueSize        int     // requests waiting in queue
    KVCacheUsagePercent     float64 // fraction of KV blocks in use (0.0–1.0)
}
```

### EndpointPickerConfig (YAML API, `inference.networking.x-k8s.io/v1alpha1`)

```yaml
apiVersion: inference.networking.x-k8s.io/v1alpha1
kind: EndpointPickerConfig
plugins:
  - type: <plugin-type-string>    # matches the Type constant in scorer
    name: <optional-name>         # if omitted, defaults to type string
    parameters:                   # JSON-unmarshalled into plugin config struct
      key: value
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: <name-or-type>
        weight: 1.0
```

### plugin.Plugin Interface

```go
// Plugin is the base interface all plugins must implement.
type Plugin interface {
    TypedName() TypedName
}

type TypedName struct {
    Type string
    Name string
}

// Register registers a factory function for a plugin type.
func Register(pluginType string, factory FactoryFunc)

// FactoryFunc creates a plugin instance from config.
type FactoryFunc func(name string, rawParameters json.RawMessage, handle Handle) (Plugin, error)
```

### CycleState (read/write per-request state across plugins)

```go
// Write stores a value keyed by StateKey.
func (c *CycleState) Write(key plugin.StateKey, val plugin.StateData)

// ReadCycleStateKey reads a typed value from CycleState.
func ReadCycleStateKey[T any](cycleState *CycleState, key plugin.StateKey) (T, error)
```

---

## Example Plugin: load_aware.go

```go
package scorer

import (
    "context"
    "encoding/json"
    "fmt"

    "sigs.k8s.io/controller-runtime/pkg/log"
    logutil "sigs.k8s.io/gateway-api-inference-extension/pkg/common/observability/logging"
    "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/plugin"
    "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling"
)

const (
    LoadAwareType           = "load-aware-scorer"
    QueueThresholdDefault   = 128
)

type loadAwareParameters struct {
    Threshold int `json:"threshold"`
}

// compile-time type assertion
var _ scheduling.Scorer = &LoadAware{}

func LoadAwareFactory(name string, rawParameters json.RawMessage, handle plugin.Handle) (plugin.Plugin, error) {
    parameters := loadAwareParameters{Threshold: QueueThresholdDefault}
    if rawParameters != nil {
        if err := json.Unmarshal(rawParameters, &parameters); err != nil {
            return nil, fmt.Errorf("failed to parse the parameters of the '%s' scorer - %w", LoadAwareType, err)
        }
    }
    return NewLoadAware(handle.Context(), parameters.Threshold).WithName(name), nil
}

func NewLoadAware(ctx context.Context, queueThreshold int) *LoadAware {
    if queueThreshold <= 0 {
        queueThreshold = QueueThresholdDefault
        log.FromContext(ctx).V(logutil.DEFAULT).Info(fmt.Sprintf("queueThreshold %d should be positive, using default queue threshold %d", queueThreshold, QueueThresholdDefault))
    }
    return &LoadAware{
        typedName:      plugin.TypedName{Type: LoadAwareType},
        queueThreshold: float64(queueThreshold),
    }
}

type LoadAware struct {
    typedName      plugin.TypedName
    queueThreshold float64
}

func (s *LoadAware) TypedName() plugin.TypedName { return s.typedName }

func (s *LoadAware) WithName(name string) *LoadAware {
    s.typedName.Name = name
    return s
}

func (s *LoadAware) Category() scheduling.ScorerCategory {
    return scheduling.Distribution
}

func (s *LoadAware) Score(_ context.Context, _ *scheduling.CycleState, _ *scheduling.LLMRequest, endpoints []scheduling.Endpoint) map[scheduling.Endpoint]float64 {
    scoredEndpoints := make(map[scheduling.Endpoint]float64)
    for _, endpoint := range endpoints {
        waitingRequests := float64(endpoint.GetMetrics().WaitingQueueSize)
        if waitingRequests == 0 {
            scoredEndpoints[endpoint] = 0.5
        } else {
            if waitingRequests > s.queueThreshold {
                waitingRequests = s.queueThreshold
            }
            scoredEndpoints[endpoint] = 0.5 * (1.0 - (waitingRequests / s.queueThreshold))
        }
    }
    return scoredEndpoints
}
```

---

## Example Plugin: precise_prefix_cache.go (key excerpts)

The PPC scorer is the reference for KV cache indexer setup. The adaptive routing scorer
follows the same setup pattern.

```go
// Key imports used:
import (
    "github.com/llm-d/llm-d-kv-cache/pkg/kvcache"
    "github.com/llm-d/llm-d-kv-cache/pkg/kvcache/kvblock"
    "github.com/llm-d/llm-d-kv-cache/pkg/kvevents"
    "github.com/llm-d/llm-d-kv-cache/pkg/kvevents/engineadapter"
    "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling"
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/preparedata"
)

// kvCacheIndexer interface (subset we need):
type kvCacheIndexer interface {
    GetPodScores(ctx context.Context, renderReq *types.RenderChatRequest, prompt, modelName string, podIdentifiers []string) (map[string]float64, error)
    ScoreTokens(ctx context.Context, tokens []uint32, modelName string, podIdentifiers []string, extraFeatures []*kvblock.BlockExtraFeatures) (map[string]float64, error)
    ComputeBlockKeys(ctx context.Context, renderReq *types.RenderChatRequest, prompt, modelName string) ([]kvblock.BlockHash, error)
    KVBlockIndex() kvblock.Index
}

// Initialization pattern (from New(), lines 161-268):
tokenProcessor, _ := kvblock.NewChunkedTokenDatabase(config.TokenProcessorConfig)
kvCacheIndexer, _ := kvcache.NewKVCacheIndexer(ctx, config.IndexerConfig, tokenProcessor)
go kvCacheIndexer.Run(ctx)

pool := kvevents.NewPool(config.KVEventsConfig, kvCacheIndexer.KVBlockIndex(), tokenProcessor, engineadapter.NewVLLMAdapter())
pool.Start(ctx)

subscribersManager := kvevents.NewSubscriberManager(pool)
if config.KVEventsConfig.ZMQEndpoint != "" {
    subscribersManager.EnsureSubscriber(ctx, "local-subscriber",
        config.KVEventsConfig.ZMQEndpoint, config.KVEventsConfig.TopicFilter, false)
}

// Two-path scoring (from getScores(), lines 666-727):
// Path A: Pre-tokenized tokens from CycleState (if tokenizer plugin ran)
if tp, err := scheduling.ReadCycleStateKey[*preparedata.TokenizedPromptState](
    cycleState, preparedata.TokenizedPromptStateKey); err == nil && len(tp.TokenIDs) > 0 {
    scores, _ = kvCacheIndexer.ScoreTokens(ctx, tp.TokenIDs, request.TargetModel, nil, nil)
}
// Path B: Fall back to raw prompt
renderReq := preparedata.ChatCompletionsToRenderChatRequest(request.Body.ChatCompletions)
scores, _ = kvCacheIndexer.GetPodScores(ctx, renderReq, "", request.TargetModel, nil)

// Pod identifier format (used in GetPodScores podIdentifiers):
addr := fmt.Sprintf("%s:%s", metadata.Address, metadata.Port)
```

---

## Plugin Registration

`pkg/plugins/register.go` — full file:

```go
package plugins

import (
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/datalayer/models"
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/filter"
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/multi"
    prerequest "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/pre-request"
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/preparedata"
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/profile"
    "github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/scorer"
    "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/plugin"
)

func RegisterAllPlugins() {
    plugin.Register(filter.ByLabelType, filter.ByLabelFactory)
    plugin.Register(filter.ByLabelSelectorType, filter.ByLabelSelectorFactory)
    plugin.Register(filter.EncodeRoleType, filter.EncodeRoleFactory)
    plugin.Register(filter.DecodeRoleType, filter.DecodeRoleFactory)
    plugin.Register(filter.PrefillRoleType, filter.PrefillRoleFactory)
    plugin.Register(prerequest.DisaggHeadersHandlerType, prerequest.DisaggHeadersHandlerFactory)
    plugin.Register(prerequest.PrefillHeaderHandlerType, prerequest.DisaggHeadersHandlerFactory) //nolint:staticcheck
    plugin.Register(profile.DataParallelProfileHandlerType, profile.DataParallelProfileHandlerFactory)
    plugin.Register(profile.DisaggProfileHandlerType, profile.DisaggProfileHandlerFactory)
    plugin.Register(profile.PdProfileHandlerType, profile.PdProfileHandlerFactory)               //nolint:staticcheck
    plugin.Register(scorer.PrecisePrefixCachePluginType, scorer.PrecisePrefixCachePluginFactory)
    plugin.Register(scorer.LoadAwareType, scorer.LoadAwareFactory)
    plugin.Register(scorer.SessionAffinityType, scorer.SessionAffinityFactory)
    plugin.Register(scorer.ActiveRequestType, scorer.ActiveRequestFactory)
    plugin.Register(scorer.NoHitLRUType, scorer.NoHitLRUFactory)
    plugin.Register(models.ModelsDataSourceType, models.ModelDataSourceFactory)
    plugin.Register(models.ModelsExtractorType, models.ModelServerExtractorFactory)
    plugin.Register(profile.PrefixBasedPDDeciderPluginType, profile.PrefixBasedPDDeciderPluginFactory)
    plugin.Register(profile.AlwaysDisaggPDDeciderPluginType, profile.AlwaysDisaggPDDeciderPluginFactory)
    plugin.Register(preparedata.TokenizerPluginType, preparedata.TokenizerPluginFactory)
    plugin.Register(profile.AlwaysDisaggMulimodalPluginType, profile.AlwaysDisaggMulimodalDeciderPluginFactory)
    plugin.Register(multi.ContextLengthAwareType, multi.ContextLengthAwareFactory)
    // ADD NEW PLUGINS HERE:
    // plugin.Register(scorer.AdaptiveRoutingType, scorer.AdaptiveRoutingFactory)
}
```

**To register the adaptive routing scorer**, add this line to `RegisterAllPlugins()`:
```go
plugin.Register(scorer.AdaptiveRoutingType, scorer.AdaptiveRoutingFactory)
```

---

## BLIS Context

### Overview

BLIS (Blackbox Inference Simulator) is a discrete-event simulator for LLM inference serving systems. It models the core control plane logic of **llm-d-inference-scheduler** (the production request routing and scheduling subsystem) and **GAIE** (Gateway API Inference Extension), a Kubernetes standard for flow control at the ingress layer.

This document describes how BLIS simulates these systems and the key abstractions that bridge evolved simulation policies to production implementations.

---

### Part 1: Architecture and Core Concepts

#### Discrete-Event Simulation (DES)

BLIS uses a shared-clock event loop that orchestrates multiple replica instances:

```
┌─────────────────────────────────────────────────────────┐
│  ClusterSimulator (shared-clock event queue)            │
│                                                         │
│  Event Loop:                                            │
│  while (clusterEvents or instanceEvents):               │
│    • Pop earliest event (by timestamp, priority, seqID) │
│    • Advance global clock                               │
│    • Execute event handlers                             │
└─────────────────────────────────────────────────────────┘
        ↓                                    ↓
    ┌───────────┐  ┌───────────┐  ┌───────────┐
    │ Instance0 │  │ Instance1 │  │ Instance2 │  ...
    │ Simulator │  │ Simulator │  │ Simulator │
    └───────────┘  └───────────┘  └───────────┘
```

#### Weighted Routing Scorers

The production system (llm-d) uses a composable scoring framework. BLIS implements the same scorers with the same semantics:

```bash
--routing-scorers "precise-prefix-cache:2,queue-depth:1,kv-utilization:1"
```

Each scorer produces per-instance scores in [0, 1]. Scores are combined as a weighted sum, and the instance with the highest score wins.

**Implemented Scorers:**

| Scorer | Range | Semantics |
|--------|-------|-----------|
| `precise-prefix-cache` | [0,1] | Bonus for KV cache hits. Min-max normalized. |
| `queue-depth` | [0,1] | Penalty for high effective load. Min-max normalized. |
| `kv-utilization` | [0,1] | Penalty for high KV cache utilization. Min-max normalized. |

**Signal Freshness (Routing Snapshot tier system, INV-7):**

Routing snapshots read instance state at different freshness tiers:
```
Tier 0 (Synchronous):   InFlightRequests (updated in real-time during routing)
Tier 1 (Immediate):     QueueDepth, BatchSize, KVUtilization (read fresh each decision)
Tier 2 (Periodic):      KV cache hash map for precise-prefix-cache (refreshed at --cache-signal-delay interval)
Tier 3 (Stale):         KV cache hash map (optional stale snapshot, modeling production delay)
```

Default `--cache-signal-delay 2000000` (2s) models llm-d's speculative TTL.

#### Key Signal Mappings

| BLIS Signal | llm-d Equivalent | Notes |
|-------------|------------------|-------|
| `QueueDepth` | `WaitingQueueSize` | Requests waiting in per-instance queue |
| `BatchSize` | `RunningRequestsSize` | Requests currently processing |
| `InFlightRequests` | **dropped** | Production dispatches sequentially |
| `KVUtilization` | `KVCacheUsagePercent` | Fraction of KV cache in use (0-1) |
| `EffectiveLoad` | `WaitingQueueSize + RunningRequestsSize` | Composite load signal |

---

## GAIE Context

GAIE's scheduling system uses a **profile-based plugin model**:
- Multiple scorers can be registered per `SchedulerProfile`
- Scorers provide normalized scores in the range `[0-1]`
- Scoring plugins are weighted and combined through the scheduler framework
- Weighting is configured at the `SchedulerProfile` configuration level
- Scorers implement the `scheduling.Scorer` interface (see Production Interfaces above)

The plugin architecture allows custom implementations by:
1. Implementing the `scheduling.Scorer` interface
2. Adding a factory function with signature `func(name string, rawParameters json.RawMessage, handle plugin.Handle) (plugin.Plugin, error)`
3. Registering in `pkg/plugins/register.go`
4. Building as part of the EPP container

---

## llm-d-inference-scheduler Context

The **llm-d-inference-scheduler** is an extensible inference gateway scheduler built on top of GAIE. It makes optimized routing decisions for LLM inference requests across model-serving pods in a cluster.

**Routing Flow:**
1. **Filtering**: Pods pass through sequential filter chains to exclude candidates
2. **Scoring**: Filtered pods are scored using weighted scorers
3. **Selection**: Highest-scored pod is selected; ties broken randomly

**Available Scorers (registered types):**

| Type String | Go constant | Go file |
|---|---|---|
| `precise-prefix-cache-scorer` | `PrecisePrefixCachePluginType` | `scorer/precise_prefix_cache.go` |
| `load-aware-scorer` | `LoadAwareType` | `scorer/load_aware.go` |
| `session-affinity-scorer` | `SessionAffinityType` | `scorer/session_affinity.go` |
| `active-request-scorer` | `ActiveRequestType` | `scorer/active_request.go` |
| `no-hit-lru-scorer` | `NoHitLRUType` | `scorer/no_hit_lru.go` |
| `kv-utilization-scorer` | *(see baseline config)* | *(built into baseline only)* |
| `queue-scorer` | *(see baseline config)* | *(built into baseline only)* |

**Key source files for adaptive scorer:**
- `pkg/plugins/scorer/` — all scorers, add `adaptive_routing.go` here
- `pkg/plugins/register.go` — add `plugin.Register(scorer.AdaptiveRoutingType, scorer.AdaptiveRoutingFactory)` here
- Reference: `pkg/plugins/scorer/precise_prefix_cache.go` — KV events setup pattern to follow
- Reference: `pkg/plugins/scorer/load_aware.go` — simplest scorer, good structural template
