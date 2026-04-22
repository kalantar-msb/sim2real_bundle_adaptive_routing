package scorer_test

import (
	"context"
	"math"
	"testing"

	k8stypes "k8s.io/apimachinery/pkg/types"
	fwkdl "sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/datalayer"
	"sigs.k8s.io/gateway-api-inference-extension/pkg/epp/framework/interface/scheduling"

	"github.com/llm-d/llm-d-inference-scheduler/pkg/plugins/scorer"
)

func makeEndpoint(name string, queueSize, runningSize int, kvPercent float64) scheduling.Endpoint {
	return scheduling.NewEndpoint(
		&fwkdl.EndpointMetadata{
			NamespacedName: k8stypes.NamespacedName{Name: name},
			Address:        "10.0.0.1",
			Port:           "8080",
		},
		&fwkdl.Metrics{
			WaitingQueueSize:    queueSize,
			RunningRequestsSize: runningSize,
			KVCacheUsagePercent: kvPercent,
		},
		nil,
	)
}

func TestAdaptiveRoutingScore_EmptyEndpoints(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	result := s.Score(context.Background(), nil, &scheduling.LLMRequest{TargetModel: "m"}, nil)
	if result != nil {
		t.Errorf("expected nil for empty endpoints, got %v", result)
	}
}

func TestAdaptiveRoutingScore_NilRequest(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	eps := []scheduling.Endpoint{makeEndpoint("a", 0, 0, 0)}
	result := s.Score(context.Background(), nil, nil, eps)
	if result != nil {
		t.Errorf("expected nil for nil request, got %v", result)
	}
}

func TestAdaptiveRoutingScore_UniformLoad_NoPrefixDiff(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	epA := makeEndpoint("a", 2, 3, 0.5)
	epB := makeEndpoint("b", 2, 3, 0.5)
	epC := makeEndpoint("c", 2, 3, 0.5)
	eps := []scheduling.Endpoint{epA, epB, epC}

	result := s.Score(context.Background(), nil, &scheduling.LLMRequest{TargetModel: "m"}, eps)
	if len(result) != 3 {
		t.Fatalf("expected 3 scores, got %d", len(result))
	}
	for ep, score := range result {
		if score != 1.0 {
			t.Errorf("endpoint %v: expected 1.0 for uniform load (no prefix diff), got %f", ep, score)
		}
	}
}

func TestAdaptiveRoutingScore_SkewedLoad_NoPrefixDiff(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	epA := makeEndpoint("a", 0, 0, 0.0)
	epB := makeEndpoint("b", 5, 5, 0.0)
	eps := []scheduling.Endpoint{epA, epB}

	result := s.Score(context.Background(), nil, &scheduling.LLMRequest{TargetModel: "m"}, eps)
	if len(result) != 2 {
		t.Fatalf("expected 2 scores, got %d", len(result))
	}
	scoreA := result[epA]
	scoreB := result[epB]
	if scoreA <= scoreB {
		t.Errorf("lighter endpoint A should score higher: A=%f B=%f", scoreA, scoreB)
	}
	if scoreA < 0 || scoreA > 1 || scoreB < 0 || scoreB > 1 {
		t.Errorf("scores out of [0,1]: A=%f B=%f", scoreA, scoreB)
	}
}

func TestAdaptiveRoutingScore_SingleEndpoint(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	ep := makeEndpoint("a", 3, 2, 0.4)
	eps := []scheduling.Endpoint{ep}

	result := s.Score(context.Background(), nil, &scheduling.LLMRequest{TargetModel: "m"}, eps)
	if len(result) != 1 {
		t.Fatalf("expected 1 score, got %d", len(result))
	}
	if result[ep] != 1.0 {
		t.Errorf("single endpoint should score 1.0, got %f", result[ep])
	}
}

func TestAdaptiveRoutingScore_HighCVDrivesLoadBalancing(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	epA := makeEndpoint("a", 0, 0, 0.0)
	epB := makeEndpoint("b", 10, 10, 0.0)
	eps := []scheduling.Endpoint{epA, epB}

	result := s.Score(context.Background(), nil, &scheduling.LLMRequest{TargetModel: "m"}, eps)

	scoreA := result[epA]
	scoreB := result[epB]
	if scoreA != 1.0 {
		t.Errorf("lightest endpoint should score 1.0, got %f", scoreA)
	}
	if scoreB != 0.0 {
		t.Errorf("heaviest endpoint should score 0.0, got %f", scoreB)
	}
}

func TestAdaptiveRoutingScore_AllScoresInRange(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	eps := []scheduling.Endpoint{
		makeEndpoint("a", 0, 1, 0.1),
		makeEndpoint("b", 3, 5, 0.5),
		makeEndpoint("c", 8, 2, 0.9),
		makeEndpoint("d", 1, 0, 0.2),
	}

	result := s.Score(context.Background(), nil, &scheduling.LLMRequest{TargetModel: "m"}, eps)
	for ep, score := range result {
		if score < 0 || score > 1 || math.IsNaN(score) {
			t.Errorf("endpoint %v: score %f out of [0,1] or NaN", ep, score)
		}
	}
}

func TestAdaptiveRoutingCategory(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	if s.Category() != scheduling.Balance {
		t.Errorf("expected Balance category, got %v", s.Category())
	}
}

func TestAdaptiveRoutingTypedName(t *testing.T) {
	s := scorer.NewAdaptiveRoutingScorerForTest(4.0, 10.0, 0.3, nil)
	tn := s.TypedName()
	if tn.Type != "adaptive-routing-scorer" {
		t.Errorf("expected type adaptive-routing-scorer, got %s", tn.Type)
	}
}
