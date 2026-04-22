**Run Summary: `ar`**
Generated: 2026-04-22T16:18:22.671578+00:00 | Scenario: adaptive-routing

**Algorithm**
- Source: `algo_transfer/algorithm.go`
- Description: Adaptive routing scorer that replaces fixed 3:2:2 weights with spread-driven adaptive blend of prefix-cache affinity and load balancing

**Translation**
- Plugin type: `adaptive-routing-scorer`
- Files created: `pkg/plugins/scorer/adaptive_routing.go`, `pkg/plugins/scorer/adaptive_routing_test.go`
- Files modified: `pkg/plugins/register.go`
- Review: 1/1 after 2 rounds

**Packages**

- `/Users/kalantar/projects/go.workspace/src/github.com/kalantar-msb/sim2real_bundle_adaptive_routing/workspace/runs/ar/cluster/experiment/pipelinerun-experiment.yaml` (sequential)

**Workloads**

- w1_prefix_heavy (x1)
- w2_cold_burst (x1)
- w3_prefix_critical (x1)

**Checklist**
- [x] Translation complete
- [x] Assembly complete
- [x] validate-assembly passed

**Verdict: READY TO DEPLOY**
