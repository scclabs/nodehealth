/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package nodehealth

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func TestPolicyPriorityAndTieBreaking(t *testing.T) {
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}
	store := NewPolicyStore(defaults, nil)

	low := &nhv1alpha1.NodeHealthPolicy{
		Name: "a-low",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 10,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolGPU: annotationValueTrue},
			},
		},
	}
	highB := &nhv1alpha1.NodeHealthPolicy{
		Name: testPolicyBHigh,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolGPU: annotationValueTrue},
			},
		},
	}
	highA := &nhv1alpha1.NodeHealthPolicy{
		Name: "a-high",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolGPU: annotationValueTrue},
			},
		},
	}

	if err := store.UpsertPolicy(low); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPolicy(highB); err != nil {
		t.Fatal(err)
	}

	node := &corev1.Node{
		Name:   testGPUNode1,
		Labels: map[string]string{testPoolGPU: annotationValueTrue},
	}
	store.UpdateNode(node)

	resolved, ok := store.ResolveForNode(node)
	if !ok || resolved.PolicyName != testPolicyBHigh {
		t.Fatalf("expected b-high, got policy=%q ok=%v", resolved.PolicyName, ok)
	}

	// Same priority 100: lexicographically smaller name ("a-high") must win.
	if err := store.UpsertPolicy(highA); err != nil {
		t.Fatal(err)
	}
	resolved, ok = store.ResolveForNode(node)
	if !ok || resolved.PolicyName != "a-high" {
		t.Fatalf("expected a-high on tie-break, got policy=%q ok=%v", resolved.PolicyName, ok)
	}

	// Node must be counted exclusively in a-high, not in b-high or a-low.
	if n, _, _ := store.PolicyPoolStats("a-high"); n != 1 {
		t.Fatalf("expected 1 node in a-high, got %d", n)
	}
	if n, _, _ := store.PolicyPoolStats(testPolicyBHigh); n != 0 {
		t.Fatalf("expected 0 nodes in b-high, got %d", n)
	}
	if n, _, _ := store.PolicyPoolStats("a-low"); n != 0 {
		t.Fatalf("expected 0 nodes in a-low, got %d", n)
	}

	// Deleting a-high promotes b-high and re-indexes the node into b-high.
	store.DeletePolicy("a-high")
	resolved, ok = store.ResolveForNode(node)
	if !ok || resolved.PolicyName != testPolicyBHigh {
		t.Fatalf("expected b-high after deleting a-high, got policy=%q ok=%v", resolved.PolicyName, ok)
	}
	if n, _, _ := store.PolicyPoolStats(testPolicyBHigh); n != 1 {
		t.Fatalf("expected 1 node in b-high after reindex, got %d", n)
	}
}

func TestPolicyIndependentQuarantineBudgets(t *testing.T) {
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}
	store := NewPolicyStore(defaults, nil)

	poolAPol := &nhv1alpha1.NodeHealthPolicy{
		Name: "h100-pool",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolKey: testPoolH100},
			},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(5)),
				MinAllowed:          new(int32(1)),
			},
		},
	}
	poolBPol := &nhv1alpha1.NodeHealthPolicy{
		Name: "a100-pool",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolKey: testPoolA100},
			},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(5)),
				MinAllowed:          new(int32(1)),
			},
		},
	}
	if err := store.UpsertPolicy(poolAPol); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPolicy(poolBPol); err != nil {
		t.Fatal(err)
	}

	h1 := &corev1.Node{Name: "h100-1", Labels: map[string]string{testPoolKey: testPoolH100}}
	h2 := &corev1.Node{Name: "h100-2", Labels: map[string]string{testPoolKey: testPoolH100}}
	a1 := &corev1.Node{Name: "a100-1", Labels: map[string]string{testPoolKey: testPoolA100}}
	a2 := &corev1.Node{Name: "a100-2", Labels: map[string]string{testPoolKey: testPoolA100}}
	for _, n := range []*corev1.Node{h1, h2, a1, a2} {
		store.UpdateNode(n)
	}

	polA, ok := store.ResolveForNode(h1)
	if !ok || polA.PolicyName != "h100-pool" {
		t.Fatalf("unexpected resolution for h1: %+v, %v", polA.PolicyName, ok)
	}
	polB, ok := store.ResolveForNode(a1)
	if !ok || polB.PolicyName != "a100-pool" {
		t.Fatalf("unexpected resolution for a1: %+v, %v", polB.PolicyName, ok)
	}

	// Exhaust pool A budget (1 of 2 nodes, limit=1).
	allowed, reason, err := polA.Budget.CanQuarantine(context.Background(), nil, h1)
	if err != nil || !allowed {
		t.Fatalf("expected h1 allowed, got allowed=%v reason=%q err=%v", allowed, reason, err)
	}
	allowed, _, err = polA.Budget.CanQuarantine(context.Background(), nil, h2)
	if err != nil || allowed {
		t.Fatalf("expected h2 blocked after pool A budget exhausted, got allowed=%v err=%v", allowed, err)
	}

	// Pool B must remain completely unaffected and allow quarantining a1.
	allowed, reason, err = polB.Budget.CanQuarantine(context.Background(), nil, a1)
	if err != nil || !allowed {
		t.Fatalf("expected a1 allowed despite pool A exhaustion, got allowed=%v reason=%q err=%v", allowed, reason, err)
	}

	// Simulate h1 actually tainted and verify stats + PoolCapacity.
	EnsureTaint(h1, DefaultUnhealthyTaintKey, TaintValueTrue)
	store.UpdateNode(h1)

	poolNodes, quarantined, limit := store.PolicyPoolStats("h100-pool")
	if poolNodes != 2 || quarantined != 1 || limit != 1 {
		t.Fatalf("unexpected h100-pool stats: nodes=%d quarantined=%d limit=%d", poolNodes, quarantined, limit)
	}
	totalNodes, totalLimit := store.PoolCapacity()
	if totalNodes != 4 || totalLimit != 2 {
		t.Fatalf("expected aggregate PoolCapacity=(4, 2), got (%d, %d)", totalNodes, totalLimit)
	}
	unhealthy, suspected := store.QuarantinedNodeCounts()
	if unhealthy != 1 || suspected != 0 {
		t.Fatalf("expected QuarantinedNodeCounts=(1, 0), got (%d, %d)", unhealthy, suspected)
	}
}

func TestPolicyFallbackToCLIDefaults(t *testing.T) {
	sel, err := labels.Parse("pool=gpu")
	if err != nil {
		t.Fatal(err)
	}
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 10,
			MinAllowed:          1,
			PoolSelector:        sel,
		},
		MinDistinctTasks: 2,
		DefaultProfile: DiagnosticProfileConfig{
			Name:  "cli-default",
			Image: "ghcr.io/scclabs/nccl:v1",
		},
	}
	store := NewPolicyStore(defaults, nil)

	gpuNode := &corev1.Node{Name: testGPUNode1, Labels: map[string]string{testPoolKey: testPoolGPU}}
	cpuNode := &corev1.Node{Name: testCPUNode1, Labels: map[string]string{testPoolKey: testPoolCPU}}
	store.UpdateNode(gpuNode)
	store.UpdateNode(cpuNode)

	res, ok := store.ResolveForNode(gpuNode)
	if !ok || res.PolicyName != "" || res.DefaultProfile.Image != "ghcr.io/scclabs/nccl:v1" {
		t.Fatalf("expected default policy match for gpuNode, got name=%q ok=%v img=%q",
			res.PolicyName, ok, res.DefaultProfile.Image)
	}
	_, ok = store.ResolveForNode(cpuNode)
	if ok {
		t.Fatal("expected cpuNode not to match default poolSelector")
	}

	total, limit := store.PoolCapacity()
	if total != 1 || limit != 1 {
		t.Fatalf("expected default PoolCapacity=(1, 1), got (%d, %d)", total, limit)
	}
}

func TestPolicySelectDiagnosticProfile(t *testing.T) {
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			Name:           "cli-fallback",
			Image:          "cli-img:v1",
			TimeoutSeconds: 300,
			MetricOperator: MetricOperatorGTE,
		},
	}
	store := NewPolicyStore(defaults, nil)
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: testPoolH100,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolGPU: testPoolH100}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: testProfileNCCLAllRed,
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:           testProfileNCCLAllRed,
						MatchReasons:   []string{testNCCLReason, testSlowReason},
						Image:          "nccl-diag:v1",
						GPUCount:       8,
						ShmSize:        testShmSize4Gi,
						ExtraResources: map[string]string{"rdma/rdma_shared_device_a": "1"},
						MinMetricValue: "350.5",
						MetricOperator: "gte",
					},
					{
						Name:           "latency-check",
						MatchReasons:   []string{"HighLatency"},
						Image:          "latency-diag:v1",
						MinMetricValue: "15.0",
						MetricOperator: "lte",
					},
				},
			},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}

	node := &corev1.Node{Name: "h1", Labels: map[string]string{testPoolGPU: testPoolH100}}
	resolved, ok := store.ResolveForNode(node)
	if !ok {
		t.Fatal("expected policy match")
	}

	p1 := resolved.SelectDiagnosticProfile("HighLatency")
	if p1.Name != "latency-check" || p1.MetricOperator != MetricOperatorLTE || p1.MinMetricValue != 15.0 {
		t.Fatalf("unexpected profile for HighLatency: %+v", p1)
	}

	p2 := resolved.SelectDiagnosticProfile(testSlowReason)
	if p2.Name != testProfileNCCLAllRed || p2.GPUCount != 8 || p2.ShmSize != testShmSize4Gi || p2.TimeoutSeconds != 300 {
		t.Fatalf("unexpected profile for SlowNode: %+v", p2)
	}
	if qty := p2.ExtraResources[corev1.ResourceName("rdma/rdma_shared_device_a")]; qty.Cmp(resource.MustParse("1")) != 0 {
		t.Fatalf("expected extra resource rdma=1, got %v", qty)
	}

	// Unknown reason falls back to DefaultProfile ("nccl-allreduce").
	p3 := resolved.SelectDiagnosticProfile("UnknownReason")
	if p3.Name != testProfileNCCLAllRed {
		t.Fatalf("expected fallback to nccl-allreduce, got %q", p3.Name)
	}
}

func TestMeasureParseAllMetricsCompareAndResourceMap(t *testing.T) {
	output := `starting benchmark...
{"metric":{"name":"rdma-latency","value":12.5,"unit":"us"}}
not a json line
{"metric":{"name":"ecc-errors","value":"0","unit":"count"}}
# Avg bus bandwidth    : 215.4
`
	all := ParseAllDiagnosticMetrics(output)
	if len(all) != 3 {
		t.Fatalf("expected 3 metrics, got %d: %+v", len(all), all)
	}
	if all[0].Name != "rdma-latency" || all[0].Value != "12.5" || all[0].Unit != "us" {
		t.Fatalf("unexpected first metric: %+v", all[0])
	}
	if all[1].Name != "ecc-errors" || all[1].Value != "0" {
		t.Fatalf("unexpected second metric: %+v", all[1])
	}
	if all[2].Name != testAvgBusBandwidth || all[2].Value != "215.4" || all[2].Unit != "GB/s" {
		t.Fatalf("unexpected third metric: %+v", all[2])
	}

	last, ok := ParseDiagnosticMetric(output)
	if !ok || last.Name != testAvgBusBandwidth {
		t.Fatalf("expected ParseDiagnosticMetric to return last metric, got %+v ok=%v", last, ok)
	}

	if !CompareMetric(200, 150, MetricOperatorGTE) || !CompareMetric(150, 150, "") || CompareMetric(149.9, 150, MetricOperatorGTE) {
		t.Fatal("unexpected CompareMetric results for gte/default")
	}
	if !CompareMetric(10, 15, MetricOperatorLTE) || !CompareMetric(15, 15, "LTE") || CompareMetric(15.1, 15, MetricOperatorLTE) {
		t.Fatal("unexpected CompareMetric results for lte")
	}

	res, err := ParseResourceMap([]string{"rdma/rdma_shared_device_a=1", " hugepages-2Mi = 1Gi ", ""})
	if err != nil {
		t.Fatalf("unexpected ParseResourceMap error: %v", err)
	}
	if len(res) != 2 {
		t.Fatalf("expected 2 resources, got %d", len(res))
	}
	if q := res[corev1.ResourceName("rdma/rdma_shared_device_a")]; q.Cmp(resource.MustParse("1")) != 0 {
		t.Fatalf("unexpected rdma quantity: %v", q)
	}
	if _, err := ParseResourceMap([]string{"bad-entry"}); err == nil {
		t.Fatal("expected error for missing '='")
	}
	if _, err := ParseResourceMap([]string{"rdma/dev=-1"}); err == nil {
		t.Fatal("expected error for negative quantity")
	}
}

func TestRulesAnnotationsExemptAndHistory(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	node := &corev1.Node{Name: "n1"}

	if IsExemptNode(node) {
		t.Fatal("expected node not exempt initially")
	}
	node.Annotations = map[string]string{ExemptAnnotation: annotationValueTrue}
	if !IsExemptNode(node) {
		t.Fatal("expected node exempt when annotation is true")
	}
	node.Annotations[ExemptAnnotation] = "false"
	if IsExemptNode(node) {
		t.Fatal("expected node not exempt when annotation is false")
	}

	if !SetQuarantineAnnotations(node, testXidTrueCond, "L1/condition", now) {
		t.Fatal("expected SetQuarantineAnnotations to return true on first call")
	}
	if node.Annotations[QuarantineReasonAnnotation] != testXidTrueCond ||
		node.Annotations[QuarantineSourceAnnotation] != "L1/condition" ||
		node.Annotations[QuarantinedAtAnnotation] != now.Format(time.RFC3339) {
		t.Fatalf("unexpected quarantine annotations: %+v", node.Annotations)
	}
	// Idempotent when reason and source are unchanged.
	if SetQuarantineAnnotations(node, testXidTrueCond, "L1/condition", now.Add(time.Minute)) {
		t.Fatal("expected SetQuarantineAnnotations to be idempotent when unchanged")
	}
	// Updating reason refreshes annotations.
	if !SetQuarantineAnnotations(node, testNCCLReason, "L3/nodereport/r1", now.Add(2*time.Minute)) {
		t.Fatal("expected SetQuarantineAnnotations to return true on change")
	}

	if !ClearQuarantineAnnotations(node) {
		t.Fatal("expected ClearQuarantineAnnotations to return true")
	}
	if ClearQuarantineAnnotations(node) {
		t.Fatal("expected second ClearQuarantineAnnotations to return false")
	}

	// Diagnostic clearance history & pruning.
	window := 24 * time.Hour
	RecordDiagnosticClear(node, now.Add(-30*time.Hour), window, 5) // will be pruned once we advance
	RecordDiagnosticClear(node, now.Add(-2*time.Hour), window, 5)
	RecordDiagnosticClear(node, now.Add(-1*time.Hour), window, 5)
	RecordDiagnosticClear(node, now, window, 2) // maxKeep=2 keeps last 2

	if count := RecentDiagnosticCount(node, now, window); count != 2 {
		t.Fatalf("expected 2 recent diagnostics after maxKeep=2, got %d (raw=%q)", count, node.Annotations[DiagHistoryAnnotation])
	}
	if count := RecentDiagnosticCount(node, now.Add(2*time.Hour), 90*time.Minute); count != 0 {
		t.Fatalf("expected 0 diagnostics within 90m window 2h later, got %d", count)
	}
	clearedAt, ok := LastClearedAt(node)
	if !ok || !clearedAt.Equal(now) {
		t.Fatalf("expected LastClearedAt=%v, got %v ok=%v", now, clearedAt, ok)
	}
}

func TestRulesConditionDetailAndCacheTransitionTime(t *testing.T) {
	transitionTime := metav1.NewTime(time.Date(2026, 12, 10, 11, 55, 0, 0, time.UTC))
	raw := &corev1.Node{
		Name: testGPUNode1,
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:               testXidCond,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: transitionTime,
					Reason:             "Xid79",
					Message:            "GPU has fallen off the bus",
				},
			},
		},
	}

	transformed, err := TransformNodeForCache(raw.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	tn := transformed.(*corev1.Node)
	if !tn.Status.Conditions[0].LastTransitionTime.Equal(&transitionTime) {
		t.Fatalf("expected LastTransitionTime preserved, got %v", tn.Status.Conditions[0].LastTransitionTime)
	}
	if tn.Status.Conditions[0].Reason != "" || tn.Status.Conditions[0].Message != "" {
		t.Fatalf("expected Reason/Message stripped, got %+v", tn.Status.Conditions[0])
	}

	rules, err := ParseConditionRules([]string{testXidTrueCond})
	if err != nil {
		t.Fatal(err)
	}
	rule, cond, ok := MatchesUnhealthyConditionWithDetail(tn, rules)
	if !ok || rule.Type != testXidCond || !cond.LastTransitionTime.Equal(&transitionTime) {
		t.Fatalf("unexpected match detail: rule=%+v cond=%+v ok=%v", rule, cond, ok)
	}
}
