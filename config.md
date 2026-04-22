# Configuration

## Shared Infrastructure

Both baseline and treatment use identical infrastructure — same tokenizer, same profile handler, same picker. Only the scoring plugins differ.

Source for baseline: [`gaie-kv-events/values.yaml`](https://github.com/llm-d/llm-d/blob/main/guides/precise-prefix-cache-aware/gaie-kv-events/values.yaml) (adapted for Qwen3-14B deployment)

## Baseline (Fixed 3:2:2 Weights)

```yaml
apiVersion: inference.networking.x-k8s.io/v1alpha1
kind: EndpointPickerConfig
plugins:
  - type: single-profile-handler
  - type: tokenizer
    parameters:
      modelName: Qwen/Qwen3-14B
      udsTokenizerConfig:
        socketFile: /tmp/tokenizer/tokenizer-uds.socket
  - type: precise-prefix-cache-scorer
    parameters:
      tokenProcessorConfig:
        blockSize: 64
      indexerConfig:
        speculativeIndexing: true
        tokenizersPoolConfig:
          modelName: Qwen/Qwen3-14B
          local: null
          hf: null
          uds:
            socketFile: /tmp/tokenizer/tokenizer-uds.socket
      kvEventsConfig:
        topicFilter: "kv@"
        concurrency: 4
        discoverPods: false
        zmqEndpoint: "tcp://*:5557"
  - type: kv-cache-utilization-scorer
  - type: queue-scorer
  - type: max-score-picker
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: precise-prefix-cache-scorer
        weight: 3.0
      - pluginRef: kv-cache-utilization-scorer
        weight: 2.0
      - pluginRef: queue-scorer
        weight: 2.0
      - pluginRef: max-score-picker
```

Scorer weights: **3:2:2** — prefix gets 3/7 = 43%, load scorers get 4/7 = 57%. Fixed weights that cannot adapt to workload conditions.

## Treatment (Adaptive Routing)

The only difference: three weighted scorers (PPC, KV utilization, queue) replaced by one `adaptive-routing-scorer`. Everything else — tokenizer, profile handler, picker — is identical to baseline.

The adaptive scorer handles KV event subscription, prefix scoring, and load scoring internally via its own `kvcache.Indexer`. It reads pre-tokenized data from CycleState (written by the shared tokenizer plugin) when available, falling back to internal tokenization otherwise.

```yaml
apiVersion: inference.networking.x-k8s.io/v1alpha1
kind: EndpointPickerConfig
plugins:
  - type: single-profile-handler
  - type: tokenizer
    parameters:
      modelName: Qwen/Qwen3-14B
      udsTokenizerConfig:
        socketFile: /tmp/tokenizer/tokenizer-uds.socket
  - type: adaptive-routing-scorer
    parameters:
      tokenProcessorConfig:
        blockSize: 64
      indexerConfig:
        tokenizersPoolConfig:
          modelName: Qwen/Qwen3-14B
          local: null
          hf: null
          uds:
            socketFile: /tmp/tokenizer/tokenizer-uds.socket
      kvEventsConfig:
        topicFilter: "kv@"
        concurrency: 4
        discoverPods: false
        zmqEndpoint: "tcp://*:5557"
      spreadSensitivity: 4.0
      qdCeiling: 10.0
      basePressureDamping: 0.3
  - type: max-score-picker
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: adaptive-routing-scorer
        weight: 1.0
      - pluginRef: max-score-picker
```

What changed from baseline:
- Three scorers and their 3:2:2 weights → one `adaptive-routing-scorer` at weight 1.0
- The adaptive blend (prefix vs load) happens inside the scorer, driven by cluster load imbalance
- All other plugins are identical

## Supporting Simulation

BLIS simulation parameters used to evaluate both configs above. Qwen3-14B on 4x H100-SXM-80GB with TP=1.

| Parameter | BLIS Flag | Value |
|---|---|---|
| Model | `--model` | Qwen/Qwen3-14B |
| GPU | `--hardware` | H100 |
| Tensor parallelism | `--tp` | 1 |
| Instances | `--num-instances` | 4 |
| Block size | `--block-size-in-tokens` | 64 |
| GPU memory utilization | `--gpu-memory-utilization` | 0.95 |
| Total KV blocks | `--total-kv-blocks` | 4719 |
| Max scheduled tokens | `--max-num-scheduled-tokens` | 2048 |
| Max running requests | `--max-num-running-reqs` | 256 |
| Max model length | `--max-model-len` | 40960 |
| Latency model | `--latency-model` | trained-physics |
| Routing policy | `--routing-policy` | weighted |
| Scorer weights (baseline) | `--routing-scorers` | precise-prefix-cache:3,queue-depth:2,kv-utilization:2 |
| Snapshot refresh | `--snapshot-refresh-interval` | 50000 (50ms) |
| Cache signal delay | `--cache-signal-delay` | 50000 (50ms) |

### Signal Staleness

`--snapshot-refresh-interval` (50ms) controls how often QueueDepth, BatchSize, and KVUtilization signals refresh. `--cache-signal-delay` (50ms) controls how stale the prefix cache block index is. Both model production's asynchronous metrics propagation.

Oracle test (iteration 5b of evolution) confirmed that reducing both to 0 produces identical results — staleness is not the bottleneck for this algorithm.
