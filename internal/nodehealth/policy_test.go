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
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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
	store.ReindexNodes([]corev1.Node{*node})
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
	store.ReindexNodes([]corev1.Node{*node})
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
		Name: testPoolH100Name,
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
		Name: testPoolA100Name,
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

	h1 := &corev1.Node{Name: testNodeH1001, Labels: map[string]string{testPoolKey: testPoolH100}}
	h2 := &corev1.Node{Name: "h100-2", Labels: map[string]string{testPoolKey: testPoolH100}}
	a1 := &corev1.Node{Name: "a100-1", Labels: map[string]string{testPoolKey: testPoolA100}}
	a2 := &corev1.Node{Name: "a100-2", Labels: map[string]string{testPoolKey: testPoolA100}}
	for _, n := range []*corev1.Node{h1, h2, a1, a2} {
		store.UpdateNode(n)
	}

	polA, ok := store.ResolveForNode(h1)
	if !ok || polA.PolicyName != testPoolH100Name {
		t.Fatalf("unexpected resolution for h1: %+v, %v", polA.PolicyName, ok)
	}
	polB, ok := store.ResolveForNode(a1)
	if !ok || polB.PolicyName != testPoolA100Name {
		t.Fatalf("unexpected resolution for a1: %+v, %v", polB.PolicyName, ok)
	}

	// Exhaust pool A budget (1 of 2 nodes, limit=1).
	allowed, reason, err := polA.Budget.CanQuarantine(h1)
	if err != nil || !allowed {
		t.Fatalf("expected h1 allowed, got allowed=%v reason=%q err=%v", allowed, reason, err)
	}
	allowed, _, err = polA.Budget.CanQuarantine(h2)
	if err != nil || allowed {
		t.Fatalf("expected h2 blocked after pool A budget exhausted, got allowed=%v err=%v", allowed, err)
	}

	// Pool B must remain completely unaffected and allow quarantining a1.
	allowed, reason, err = polB.Budget.CanQuarantine(a1)
	if err != nil || !allowed {
		t.Fatalf("expected a1 allowed despite pool A exhaustion, got allowed=%v reason=%q err=%v", allowed, reason, err)
	}

	// Simulate h1 actually tainted and verify stats + PoolCapacity.
	EnsureTaint(h1, DefaultUnhealthyTaintKey, TaintValueTrue)
	store.UpdateNode(h1)

	poolNodes, quarantined, limit := store.PolicyPoolStats(testPoolH100Name)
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

	if !CompareMetric(200, 150, MetricOperatorGTE) || !CompareMetric(150, 150, "") || CompareMetric(149.9, 150, MetricOperatorGTE) {
		t.Fatal("unexpected CompareMetric results for gte/default")
	}
	if !CompareMetric(10, 15, MetricOperatorLTE) || !CompareMetric(15, 15, "LTE") || CompareMetric(15.1, 15, MetricOperatorLTE) {
		t.Fatal("unexpected CompareMetric results for lte")
	}
	if !CompareMetric(0, 0, MetricOperatorEQ) || CompareMetric(1, 0, MetricOperatorEQ) {
		t.Fatal("unexpected CompareMetric results for eq")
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

const testKubeletReadyMsg = "kubelet is posting ready status"

func TestRulesConditionDetailAndCacheTransitionTime(t *testing.T) {
	transitionTime := metav1.NewTime(time.Date(2026, 12, 10, 11, 55, 0, 0, time.UTC))
	raw := &corev1.Node{
		Name: testGPUNode1,
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:               corev1.NodeReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: transitionTime,
					Reason:             "KubeletReady",
					Message:            testKubeletReadyMsg,
				},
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
		t.Fatalf("expected nominal condition Reason/Message stripped, got %+v", tn.Status.Conditions[0])
	}
	if tn.Status.Conditions[1].Reason != "" || tn.Status.Conditions[1].Message != "GPU has fallen off the bus" {
		t.Fatalf("expected abnormal condition Reason stripped and Message preserved, got %+v", tn.Status.Conditions[1])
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

func TestAnnotationWhitelistInTransformNodeForCache(t *testing.T) {
	raw := &corev1.Node{
		Name: testGPUNode1,
		Annotations: map[string]string{
			ExemptAnnotation:                        annotationValueTrue,
			QuarantineReasonAnnotation:              "GPUXidError",
			"flannel.alpha.coreos.com/backend-data": `{"VNI":1}`,
			"csi.volume.kubernetes.io/nodeid":       `{"driver":"abc"}`,
			lastAppliedAnnotation:                   `{"kind":"Node"}`,
		},
	}

	transformed, err := TransformNodeForCache(raw.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	tn := transformed.(*corev1.Node)
	if len(tn.Annotations) != 2 {
		t.Fatalf("expected 2 nodehealth annotations kept, got %d: %+v", len(tn.Annotations), tn.Annotations)
	}
	if tn.Annotations[ExemptAnnotation] != annotationValueTrue || tn.Annotations[QuarantineReasonAnnotation] != "GPUXidError" {
		t.Fatalf("unexpected kept annotations: %+v", tn.Annotations)
	}

	// When only external annotations exist, Annotations must be set to nil.
	onlyExternal := &corev1.Node{
		Name: "n-ext",
		Annotations: map[string]string{
			"cilium.io/network-identity":   "12345",
			"node.alpha.kubernetes.io/ttl": "0",
		},
	}
	transformedExt, err := TransformNodeForCache(onlyExternal.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	if transformedExt.(*corev1.Node).Annotations != nil {
		t.Fatalf("expected Annotations=nil when no nodehealth keys exist, got %+v", transformedExt.(*corev1.Node).Annotations)
	}
}

func TestPolicyGenerationIdempotencyAndPreserveReservations(t *testing.T) {
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}
	store := NewPolicyStore(defaults, nil)

	const policyName = "gen-idempotent-pool"
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       policyName,
		Generation: 1,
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
	needsReindex, err := store.UpsertPolicyChanged(pol)
	if err != nil || !needsReindex {
		t.Fatalf("expected initial upsert needsReindex=true, got needsReindex=%v err=%v", needsReindex, err)
	}

	n1 := &corev1.Node{Name: "gen-node-1", Labels: map[string]string{testPoolKey: testPoolH100}}
	n2 := &corev1.Node{Name: "gen-node-2", Labels: map[string]string{testPoolKey: testPoolH100}}
	store.UpdateNode(n1)
	store.UpdateNode(n2)

	// Take the only budget slot via optimistic reservation on n1.
	resolved, ok := store.ResolveForNode(n1)
	if !ok {
		t.Fatal("expected n1 to match gen-idempotent-pool")
	}
	allowed, _, err := resolved.Budget.CanQuarantine(n1)
	if err != nil || !allowed {
		t.Fatalf("expected n1 reservation allowed, got allowed=%v err=%v", allowed, err)
	}

	// Re-upserting with the same Generation must be a lock-free O(1) no-op and preserve the reservation.
	needsReindex, err = store.UpsertPolicyChanged(pol)
	if err != nil || needsReindex {
		t.Fatalf("expected same-generation upsert to be no-op, got needsReindex=%v err=%v", needsReindex, err)
	}
	resolved, _ = store.ResolveForNode(n2)
	allowed, _, err = resolved.Budget.CanQuarantine(n2)
	if err != nil || allowed {
		t.Fatalf("expected n2 blocked because n1 reservation was preserved, got allowed=%v err=%v", allowed, err)
	}

	// Updating a non-selector field (Generation=2) must reuse PoolTracker and preserve n1's reservation.
	polV2 := pol.DeepCopy()
	polV2.Generation = 2
	polV2.Spec.Aggregation = &nhv1alpha1.AggregationSpec{MinDistinctTasks: new(int32(3))}
	needsReindex, err = store.UpsertPolicyChanged(polV2)
	if err != nil || needsReindex {
		t.Fatalf("expected non-selector update needsReindex=false, got needsReindex=%v err=%v", needsReindex, err)
	}
	resolved, _ = store.ResolveForNode(n2)
	if resolved.MinDistinctTasks != 3 {
		t.Fatalf("expected updated MinDistinctTasks=3, got %d", resolved.MinDistinctTasks)
	}
	allowed, _, err = resolved.Budget.CanQuarantine(n2)
	if err != nil || allowed {
		t.Fatalf("expected n2 still blocked after non-selector update, got allowed=%v err=%v", allowed, err)
	}
	if n, _, _ := store.PolicyPoolStats(policyName); n != 2 {
		t.Fatalf("expected pool size 2 preserved, got %d", n)
	}
}

func TestPolicyQuarantinedNodeCountsMatchesPoolCapacity(t *testing.T) {
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 10,
			MinAllowed:          1,
			PoolSelector:        labels.SelectorFromSet(labels.Set{testPoolKey: testPoolGPU}),
		},
	}
	store := NewPolicyStore(defaults, nil)

	polA := &nhv1alpha1.NodeHealthPolicy{
		Name:       "pool-a",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(50)), MinAllowed: new(int32(1))},
		},
	}
	polB := &nhv1alpha1.NodeHealthPolicy{
		Name:       "pool-b",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolA100}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(50)), MinAllowed: new(int32(1))},
		},
	}
	if err := store.UpsertPolicy(polA); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPolicy(polB); err != nil {
		t.Fatal(err)
	}

	h1 := &corev1.Node{Name: "h1", Labels: map[string]string{testPoolKey: testPoolH100}}
	EnsureTaint(h1, DefaultUnhealthyTaintKey, TaintValueTrue)
	a1 := &corev1.Node{Name: "a1", Labels: map[string]string{testPoolKey: testPoolA100}}
	EnsureTaint(a1, DefaultSuspectedTaintKey, TaintValueTrue)
	// Unmanaged node tainted in defaultTracker only; must NOT be counted when policies are active.
	cpu1 := &corev1.Node{Name: "cpu1", Labels: map[string]string{testPoolKey: testPoolCPU}}
	EnsureTaint(cpu1, DefaultUnhealthyTaintKey, TaintValueTrue)

	for _, n := range []*corev1.Node{h1, a1, cpu1} {
		store.UpdateNode(n)
	}

	totalNodes, totalLimit := store.PoolCapacity()
	if totalNodes != 2 || totalLimit != 2 {
		t.Fatalf("expected PoolCapacity=(2, 2), got (%d, %d)", totalNodes, totalLimit)
	}
	unhealthy, suspected := store.QuarantinedNodeCounts()
	if unhealthy != 1 || suspected != 1 {
		t.Fatalf("expected QuarantinedNodeCounts=(1, 1) matching active policies, got (%d, %d)", unhealthy, suspected)
	}
}

func TestPolicySecurityCeilingAndControllerReason(t *testing.T) {
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}
	store := NewPolicyStore(defaults, nil)
	store.SetSecurityConfig(PolicySecurityConfig{
		AllowHostNetwork:     false,
		AllowIPCLock:         false,
		AllowedImagePrefixes: []string{"ghcr.io/scclabs/"},
	})

	cases := []struct {
		name    string
		profile nhv1alpha1.DiagnosticProfile
	}{
		{
			name: "rejects hostNetwork",
			profile: nhv1alpha1.DiagnosticProfile{
				Name:        "p1",
				Image:       "ghcr.io/scclabs/diag:v1",
				HostNetwork: true,
			},
		},
		{
			name: "rejects allowIPCLock",
			profile: nhv1alpha1.DiagnosticProfile{
				Name:         "p2",
				Image:        "ghcr.io/scclabs/diag:v1",
				AllowIPCLock: true,
			},
		},
		{
			name: "rejects disallowed image prefix",
			profile: nhv1alpha1.DiagnosticProfile{
				Name:  "p3",
				Image: "docker.io/evil/miner:latest",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pol := &nhv1alpha1.NodeHealthPolicy{
				Name:       "sec-pol",
				Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{
						Profiles: []nhv1alpha1.DiagnosticProfile{tc.profile},
					},
				},
			}
			err := store.UpsertPolicy(pol)
			if err == nil {
				t.Fatal("expected SecurityPolicyError, got nil")
			}
			if _, ok := errors.AsType[*SecurityPolicyError](err); !ok {
				t.Fatalf("expected *SecurityPolicyError, got %T: %v", err, err)
			}
		})
	}

	// Verify NodeHealthPolicyReconciler records Reason="SecurityPolicyViolation".
	s := testScheme(t)
	badPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "bad-sec-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:        "rdma",
						Image:       "ghcr.io/scclabs/rdma:v1",
						HostNetwork: true,
					},
				},
			},
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(badPol).
		WithStatusSubresource(badPol).
		Build()
	rec := &NodeHealthPolicyReconciler{
		Client:   c,
		Policies: store,
	}
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: badPol.Name}); err != nil {
		t.Fatal(err)
	}
	var got nhv1alpha1.NodeHealthPolicy
	if err := c.Get(context.Background(), types.NamespacedName{Name: badPol.Name}, &got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, conditionTypeReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "SecurityPolicyViolation" {
		t.Fatalf("expected Ready=False Reason=SecurityPolicyViolation, got %+v", cond)
	}

	// Allowing the capabilities and matching prefix succeeds.
	store.SetSecurityConfig(PolicySecurityConfig{
		AllowHostNetwork:     true,
		AllowIPCLock:         true,
		AllowedImagePrefixes: []string{"ghcr.io/scclabs/"},
	})
	goodPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "good-sec-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:         "rdma",
						Image:        "ghcr.io/scclabs/rdma:v1",
						HostNetwork:  true,
						AllowIPCLock: true,
					},
				},
			},
		},
	}
	if err := store.UpsertPolicy(goodPol); err != nil {
		t.Fatalf("expected policy allowed when within security ceiling, got %v", err)
	}
}

func TestPolicyDiagnosticProfileArgsAndAcceleratorResource(t *testing.T) {
	// Default AcceleratorResource falls back to nvidia.com/gpu.
	storeDefault := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}, nil)
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "exec-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolGPU}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "nccl",
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:     "nccl",
						Image:    "ghcr.io/scclabs/nccl-exec:v1",
						Command:  []string{"/usr/local/bin/all_reduce_perf"},
						Args:     []string{"-b", "8", "-e", "128M", "-g", "8"},
						GPUCount: 8,
					},
				},
			},
		},
	}
	if err := storeDefault.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{Name: testGPUNode1, Labels: map[string]string{testPoolKey: testPoolGPU}}
	resolved, ok := storeDefault.ResolveForNode(node)
	if !ok {
		t.Fatal("expected policy match")
	}
	prof := resolved.SelectDiagnosticProfile("")
	if !slices.Equal(prof.Args, []string{"-b", "8", "-e", "128M", "-g", "8"}) {
		t.Fatalf("unexpected compiled Args: %+v", prof.Args)
	}
	if prof.AcceleratorResource != DefaultAcceleratorResource {
		t.Fatalf("expected default AcceleratorResource=%q, got %q", DefaultAcceleratorResource, prof.AcceleratorResource)
	}

	// Custom AcceleratorResource inherited from defaults.DefaultProfile.
	storeAMD := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			AcceleratorResource: testAccelAMD,
		},
	}, nil)
	if err := storeAMD.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}
	resolvedAMD, ok := storeAMD.ResolveForNode(node)
	if !ok {
		t.Fatal("expected AMD policy match")
	}
	if got := resolvedAMD.SelectDiagnosticProfile("").AcceleratorResource; got != testAccelAMD {
		t.Fatalf("expected AcceleratorResource=%s, got %q", testAccelAMD, got)
	}

	// CPULimit and MemoryLimit inherited from defaults.DefaultProfile.
	storeLimits := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			CPULimit:    "2",
			MemoryLimit: testMemLimit2Gi,
		},
	})
	if err := storeLimits.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}
	resolvedLimits, ok := storeLimits.ResolveForNode(node)
	if !ok {
		t.Fatal("expected limits policy match")
	}
	profLimits := resolvedLimits.SelectDiagnosticProfile("")
	if profLimits.CPULimit != "2" || profLimits.MemoryLimit != testMemLimit2Gi {
		t.Fatalf("expected CPULimit=2 MemoryLimit=%s, got cpu=%q mem=%q", testMemLimit2Gi, profLimits.CPULimit, profLimits.MemoryLimit)
	}
}

func TestPolicyNodeEventHandlerHeartbeatPruningAndTaintOnlyRouting(t *testing.T) {
	const (
		hbH100Pool = "hb-h100-pool"
		hbA100Pool = "hb-a100-pool"
	)
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	})
	polH100 := &nhv1alpha1.NodeHealthPolicy{
		Name:       hbH100Pool,
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
		},
	}
	polA100 := &nhv1alpha1.NodeHealthPolicy{
		Name:       hbA100Pool,
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolA100}},
		},
	}
	if err := store.UpsertPolicy(polH100); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPolicy(polA100); err != nil {
		t.Fatal(err)
	}

	handler := store.NodeEventHandler()
	h1 := &corev1.Node{
		Name:   "hb-h100-1",
		Labels: map[string]string{testPoolKey: testPoolH100},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
	a1 := &corev1.Node{
		Name:   "hb-a100-1",
		Labels: map[string]string{testPoolKey: testPoolA100},
	}
	handler.OnAdd(h1, false)
	handler.OnAdd(a1, false)

	verAfterAdd := store.StatsVersion()
	if verAfterAdd == 0 {
		t.Fatal("expected StatsVersion > 0 after adding nodes")
	}

	// Steady-state heartbeat (only LastHeartbeatTime changed) must be pruned
	// without bumping StatsVersion or mutating trackers.
	h1Heartbeat := h1.DeepCopy()
	h1Heartbeat.ResourceVersion = "2"
	h1Heartbeat.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	handler.OnUpdate(h1, h1Heartbeat)

	if got := store.StatsVersion(); got != verAfterAdd {
		t.Fatalf("expected steady-state heartbeat not to bump StatsVersion (want %d, got %d)", verAfterAdd, got)
	}

	// Taint-only update (labels unchanged) must route to the owner pool in O(1)
	// and bump StatsVersion.
	h1Tainted := h1Heartbeat.DeepCopy()
	EnsureTaint(h1Tainted, DefaultSuspectedTaintKey, TaintValueTrue)
	handler.OnUpdate(h1Heartbeat, h1Tainted)

	verAfterTaint := store.StatsVersion()
	if verAfterTaint <= verAfterAdd {
		t.Fatalf("expected taint-only update to bump StatsVersion (prev=%d, cur=%d)", verAfterAdd, verAfterTaint)
	}
	if n, q, _ := store.PolicyPoolStats(hbH100Pool); n != 1 || q != 1 {
		t.Fatalf("expected %s (1, 1), got (%d, %d)", hbH100Pool, n, q)
	}
	if n, q, _ := store.PolicyPoolStats(hbA100Pool); n != 1 || q != 0 {
		t.Fatalf("expected %s untouched (1, 0), got (%d, %d)", hbA100Pool, n, q)
	}

	// Label-change update moves h1 from hbH100Pool to hbA100Pool.
	h1Relabeled := h1Tainted.DeepCopy()
	h1Relabeled.Labels[testPoolKey] = testPoolA100
	handler.OnUpdate(h1Tainted, h1Relabeled)

	verAfterRelabel := store.StatsVersion()
	if verAfterRelabel <= verAfterTaint {
		t.Fatalf("expected label change to bump StatsVersion (prev=%d, cur=%d)", verAfterTaint, verAfterRelabel)
	}
	if n, q, _ := store.PolicyPoolStats(hbH100Pool); n != 0 || q != 0 {
		t.Fatalf("expected %s (0, 0) after relabel, got (%d, %d)", hbH100Pool, n, q)
	}
	if n, q, _ := store.PolicyPoolStats(hbA100Pool); n != 2 || q != 1 {
		t.Fatalf("expected %s (2, 1) after relabel, got (%d, %d)", hbA100Pool, n, q)
	}

	// Deleting the node removes it from its owner pool and bumps StatsVersion.
	handler.OnDelete(h1Relabeled)
	if store.StatsVersion() <= verAfterRelabel {
		t.Fatal("expected delete to bump StatsVersion")
	}
	if n, q, _ := store.PolicyPoolStats(hbA100Pool); n != 1 || q != 0 {
		t.Fatalf("expected %s (1, 0) after delete, got (%d, %d)", hbA100Pool, n, q)
	}
}

func TestReportTrackerLockFreePhaseCounts(t *testing.T) {
	tr := NewReportTracker()

	// Empty phase defaults to Pending.
	r1 := &nhv1alpha1.NodeReport{Name: "r1"}
	r2 := &nhv1alpha1.NodeReport{Name: "r2", Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseBlockedByBudget}}
	r3 := &nhv1alpha1.NodeReport{Name: "r3", Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing}}
	tr.UpdateReport(r1)
	tr.UpdateReport(r2)
	tr.UpdateReport(r3)

	if got := tr.ReportPhaseCount(nhv1alpha1.ReportPhasePending); got != 1 {
		t.Fatalf("expected Pending=1, got %d", got)
	}
	if got := tr.ReportPhaseCount(nhv1alpha1.ReportPhaseBlockedByBudget); got != 1 {
		t.Fatalf("expected BlockedByBudget=1, got %d", got)
	}
	if got := tr.ReportPhaseCount(nhv1alpha1.ReportPhaseDiagnosing); got != 1 {
		t.Fatalf("expected Diagnosing=1, got %d", got)
	}
	if got := tr.ReportPhaseCount(nhv1alpha1.NodeReportPhase("Unknown")); got != 0 {
		t.Fatalf("expected Unknown=0, got %d", got)
	}

	// Same-phase update is a no-op.
	tr.UpdateReport(r1)
	if got := tr.ReportPhaseCount(nhv1alpha1.ReportPhasePending); got != 1 {
		t.Fatalf("expected Pending still 1, got %d", got)
	}

	// Transition r1: Pending -> Diagnosing -> ConfirmedUnhealthy.
	r1.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
	tr.UpdateReport(r1)
	if tr.ReportPhaseCount(nhv1alpha1.ReportPhasePending) != 0 || tr.ReportPhaseCount(nhv1alpha1.ReportPhaseDiagnosing) != 2 {
		t.Fatalf("unexpected counts after Pending->Diagnosing: pending=%d diagnosing=%d",
			tr.ReportPhaseCount(nhv1alpha1.ReportPhasePending), tr.ReportPhaseCount(nhv1alpha1.ReportPhaseDiagnosing))
	}

	r1.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
	tr.UpdateReport(r1)
	if tr.ReportPhaseCount(nhv1alpha1.ReportPhaseDiagnosing) != 1 || tr.ReportPhaseCount(nhv1alpha1.ReportPhaseConfirmedUnhealthy) != 1 {
		t.Fatalf("unexpected counts after Diagnosing->ConfirmedUnhealthy: diagnosing=%d confirmed=%d",
			tr.ReportPhaseCount(nhv1alpha1.ReportPhaseDiagnosing), tr.ReportPhaseCount(nhv1alpha1.ReportPhaseConfirmedUnhealthy))
	}

	// Delete reports and verify zero counts.
	tr.DeleteReport("r1")
	tr.DeleteReport("r1") // idempotent delete
	tr.DeleteReport("r2")
	tr.DeleteReport("r3")
	for _, p := range []nhv1alpha1.NodeReportPhase{
		nhv1alpha1.ReportPhasePending,
		nhv1alpha1.ReportPhaseBlockedByBudget,
		nhv1alpha1.ReportPhaseDiagnosing,
		nhv1alpha1.ReportPhaseCleared,
		nhv1alpha1.ReportPhaseConfirmedUnhealthy,
	} {
		if got := tr.ReportPhaseCount(p); got != 0 {
			t.Fatalf("expected zero count for %s after deleting all reports, got %d", p, got)
		}
	}

	// Concurrent reads and writes under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 200 {
			tr.UpdateReport(&nhv1alpha1.NodeReport{Name: "conc", Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhasePending}})
			tr.UpdateReport(&nhv1alpha1.NodeReport{Name: "conc", Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseCleared}})
			tr.DeleteReport("conc")
		}
	}()
	go func() {
		defer wg.Done()
		for range 200 {
			_ = tr.ReportPhaseCount(nhv1alpha1.ReportPhasePending)
			_ = tr.ReportPhaseCount(nhv1alpha1.ReportPhaseCleared)
		}
	}()
	wg.Wait()
}

func TestPolicyReconcilerSkipsStatusWhenVersionUnchanged(t *testing.T) {
	s := testScheme(t)
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "version-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
		},
	}
	node := &corev1.Node{
		Name:   "h100-v1",
		Labels: map[string]string{testPoolKey: testPoolH100},
	}

	var statusUpdates int
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(pol, node).
		WithStatusSubresource(pol).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" {
					statusUpdates++
				}
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	})
	rec := &NodeHealthPolicyReconciler{
		Client:                c,
		Policies:              store,
		StatusRefreshInterval: 10 * time.Second,
	}

	ctx := context.Background()
	req := ctrl.Request{Name: pol.Name}

	// First reconcile compiles policy, reindexes nodes, and writes status.
	res, err := rec.Reconcile(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != 10*time.Second {
		t.Fatalf("expected RequeueAfter=10s, got %v", res.RequeueAfter)
	}
	if statusUpdates != 1 {
		t.Fatalf("expected 1 status update on initial reconcile, got %d", statusUpdates)
	}

	// Second reconcile with unchanged StatsVersion must short-circuit without
	// calling Status().Update.
	res, err = rec.Reconcile(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != 10*time.Second {
		t.Fatalf("expected RequeueAfter=10s on steady-state skip, got %v", res.RequeueAfter)
	}
	if statusUpdates != 1 {
		t.Fatalf("expected steady-state reconcile to skip status update (got %d updates)", statusUpdates)
	}

	// Mutating node quarantine state bumps StatsVersion and triggers status refresh.
	tainted := node.DeepCopy()
	EnsureTaint(tainted, DefaultUnhealthyTaintKey, TaintValueTrue)
	store.UpdateNode(tainted)

	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if statusUpdates != 2 {
		t.Fatalf("expected status update after StatsVersion bump, got %d", statusUpdates)
	}
	var got nhv1alpha1.NodeHealthPolicy
	if err := c.Get(ctx, types.NamespacedName{Name: pol.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.PoolNodes != 1 || got.Status.QuarantinedNodes != 1 {
		t.Fatalf("expected PoolNodes=1 QuarantinedNodes=1, got (%d, %d)", got.Status.PoolNodes, got.Status.QuarantinedNodes)
	}

	// Deleting the policy clears lastVersion entry.
	if err := c.Delete(ctx, &got); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, exists := rec.lastVersion.Load(pol.Name); exists {
		t.Fatal("expected lastVersion entry removed after policy deletion")
	}
}

func TestPolicyDiagnosticProfileRuntimeClassAndLimits(t *testing.T) {
	const (
		defaultRC      = "nvidia"
		overrideRC     = "nvidia-cdi"
		defaultMemLim  = "1Gi"
		overrideMemLim = "8Gi"
		badBenchImage  = "registry.example.com/bench:v1"
	)
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			RuntimeClassName: defaultRC,
			CPULimit:         "2",
			MemoryLimit:      defaultMemLim,
		},
	}
	store := NewPolicyStore(defaults, nil)

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: "rtx-5090-pool",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolKey: testPoolGPU},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "inherit",
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:  "inherit",
						Image: "cr.example.com/nccl-tests:v1",
					},
					{
						Name:             "override",
						MatchReasons:     []string{"NCCLTimeout"},
						Image:            "cr.example.com/nccl-tests:v1",
						RuntimeClassName: overrideRC,
						CPULimit:         "4",
						MemoryLimit:      overrideMemLim,
					},
				},
			},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatalf("unexpected UpsertPolicy error: %v", err)
	}

	node := &corev1.Node{Name: testGPUNode1, Labels: map[string]string{testPoolKey: testPoolGPU}}
	resolved, ok := store.ResolveForNode(node)
	if !ok {
		t.Fatal("expected policy to match node")
	}

	inherited := resolved.SelectDiagnosticProfile("UnknownReason")
	if inherited.RuntimeClassName != defaultRC || inherited.CPULimit != "2" || inherited.MemoryLimit != defaultMemLim {
		t.Fatalf("unexpected inherited profile values: rc=%q cpu=%q mem=%q",
			inherited.RuntimeClassName, inherited.CPULimit, inherited.MemoryLimit)
	}

	overridden := resolved.SelectDiagnosticProfile("NCCLTimeout")
	if overridden.RuntimeClassName != overrideRC || overridden.CPULimit != "4" || overridden.MemoryLimit != overrideMemLim {
		t.Fatalf("unexpected overridden profile values: rc=%q cpu=%q mem=%q",
			overridden.RuntimeClassName, overridden.CPULimit, overridden.MemoryLimit)
	}

	for _, tc := range []struct {
		name string
		prof nhv1alpha1.DiagnosticProfile
	}{
		{
			name: "invalid runtimeClassName",
			prof: nhv1alpha1.DiagnosticProfile{Name: "bad-rc", Image: badBenchImage, RuntimeClassName: "INVALID_RC"},
		},
		{
			name: "invalid cpuLimit",
			prof: nhv1alpha1.DiagnosticProfile{Name: "bad-cpu", Image: badBenchImage, CPULimit: "not-a-qty"},
		},
		{
			name: "negative memoryLimit",
			prof: nhv1alpha1.DiagnosticProfile{Name: "neg-mem", Image: badBenchImage, MemoryLimit: "-1Gi"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badPol := &nhv1alpha1.NodeHealthPolicy{
				Name: "bad-" + tc.prof.Name,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{
						Profiles: []nhv1alpha1.DiagnosticProfile{tc.prof},
					},
				},
			}
			if err := store.UpsertPolicy(badPol); err == nil {
				t.Fatalf("expected UpsertPolicy to reject %s", tc.name)
			}
		})
	}
}

func TestPolicyInformerAddAndDeleteStillTriggerReindexInReconciler(t *testing.T) {
	s := testScheme(t)
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}
	store := NewPolicyStore(defaults, nil)

	n1 := &corev1.Node{Name: "gpu-1", Labels: map[string]string{testPoolKey: testPoolGPU}}
	n2 := &corev1.Node{Name: "gpu-2", Labels: map[string]string{testPoolKey: testPoolGPU}}
	polHigh := &nhv1alpha1.NodeHealthPolicy{
		Name:       "pool-high",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolGPU}},
		},
	}
	polLow := &nhv1alpha1.NodeHealthPolicy{
		Name:       "pool-low",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     50,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolGPU}},
		},
	}

	// Simulate Node informer delivering nodes before policies exist.
	store.UpdateNode(n1)
	store.UpdateNode(n2)

	// Simulate NodeHealthPolicy informer firing OnAdd BEFORE Reconcile runs.
	store.OnAdd(polLow, false)
	store.OnAdd(polHigh, false)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeHealthPolicy{}).
		WithObjects(n1, n2, polHigh, polLow).
		Build()

	rec := &NodeHealthPolicyReconciler{
		Client:   c,
		Policies: store,
	}

	// Reconcile must still reindex cluster nodes even though OnAdd already cached Generation=1.
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: polHigh.Name}); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: polLow.Name}); err != nil {
		t.Fatal(err)
	}

	var gotHigh nhv1alpha1.NodeHealthPolicy
	if err := c.Get(context.Background(), types.NamespacedName{Name: polHigh.Name}, &gotHigh); err != nil {
		t.Fatal(err)
	}
	if gotHigh.Status.PoolNodes != 2 || gotHigh.Status.BudgetLimit != 1 {
		t.Fatalf("expected pool-high PoolNodes=2 BudgetLimit=1 after informer OnAdd race, got (%d, %d)",
			gotHigh.Status.PoolNodes, gotHigh.Status.BudgetLimit)
	}
	if store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=false after reindex completed")
	}

	// Simulate polHigh deletion: informer OnDelete fires BEFORE Reconcile sees NotFound.
	if err := c.Delete(context.Background(), &gotHigh); err != nil {
		t.Fatal(err)
	}
	store.OnDelete(&gotHigh)
	if !store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=true after OnDelete with remaining policy")
	}
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: polHigh.Name}); err != nil {
		t.Fatal(err)
	}
	if store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=false after NotFound reconcile reindexed remaining policies")
	}
	if n, _, limit := store.PolicyPoolStats(polLow.Name); n != 2 || limit != 1 {
		t.Fatalf("expected pool-low to inherit 2 nodes (limit=1) after pool-high deleted, got (%d, %d)", n, limit)
	}
}
