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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	testGPUThrottledCond = "GPUThrottled"
	testGPUPoolLabel     = "gpu-pool"
	testStatusTrue       = "True"
	testSlowProfile      = "slow-node-verify"
)

func TestEvaluateConditionRulesPriorityAndHoldDurations(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	zero := time.Duration(0)
	hold3m := 3 * time.Minute
	hold30s := 30 * time.Second

	rules := []ConditionRule{
		{
			Type:            testXidCond,
			UnhealthyStatus: corev1.ConditionTrue,
			Action:          nhv1alpha1.ConditionActionUnhealthy,
			HoldDuration:    &zero,
		},
		{
			Type:            "GPUHealthy",
			UnhealthyStatus: corev1.ConditionFalse,
			Action:          nhv1alpha1.ConditionActionUnhealthy,
			HoldDuration:    &hold30s,
		},
		{
			Type:            testGPUThrottledCond,
			UnhealthyStatus: corev1.ConditionTrue,
			Action:          nhv1alpha1.ConditionActionSuspected,
			HoldDuration:    &hold3m,
			ReportReason:    testGPUThrottledCond,
		},
	}

	// Case 1: Only GPUThrottled active for 1m (< 3m hold) -> SuspectedWait = 2m.
	n1 := &corev1.Node{
		Name: testNode1,
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:               testGPUThrottledCond,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(now.Add(-time.Minute)),
			}},
		},
	}
	ev1 := EvaluateConditionRules(n1, rules, time.Minute, now)
	if ev1.ReadyUnhealthy != nil || ev1.ReadySuspected != nil {
		t.Fatalf("expected no ready rule yet, got %+v", ev1)
	}
	if ev1.SuspectedWait != 2*time.Minute {
		t.Fatalf("SuspectedWait = %s, want 2m", ev1.SuspectedWait)
	}

	// Case 2: GPUThrottled elapsed (4m) AND GPUXidError just fired (0s hold) -> ReadyUnhealthy wins.
	n2 := &corev1.Node{
		Name: "gn-2",
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:               testGPUThrottledCond,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now.Add(-4 * time.Minute)),
				},
				{
					Type:               testXidCond,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now),
				},
			},
		},
	}
	ev2 := EvaluateConditionRules(n2, rules, time.Minute, now)
	if ev2.ReadyUnhealthy == nil || ev2.ReadyUnhealthy.Rule.Type != testXidCond {
		t.Fatalf("expected GPUXidError ReadyUnhealthy, got %+v", ev2.ReadyUnhealthy)
	}
	if ev2.ReadySuspected == nil || ev2.ReadySuspected.Rule.Type != testGPUThrottledCond {
		t.Fatalf("expected GPUThrottled ReadySuspected, got %+v", ev2.ReadySuspected)
	}

	// Case 3: GPUThrottled elapsed (4m) AND GPUHealthy=False still holding (10s elapsed < 30s) ->
	// both ReadySuspected and UnhealthyWait=20s are reported so hard fault requeue is preserved.
	n3 := &corev1.Node{
		Name: "gn-3",
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:               testGPUThrottledCond,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now.Add(-4 * time.Minute)),
				},
				{
					Type:               "GPUHealthy",
					Status:             corev1.ConditionFalse,
					LastTransitionTime: metav1.NewTime(now.Add(-10 * time.Second)),
				},
			},
		},
	}
	ev3 := EvaluateConditionRules(n3, rules, time.Minute, now)
	if ev3.ReadyUnhealthy != nil {
		t.Fatalf("expected ReadyUnhealthy nil while holding, got %+v", ev3.ReadyUnhealthy)
	}
	if ev3.ReadySuspected == nil || ev3.ReadySuspected.Rule.Type != testGPUThrottledCond {
		t.Fatalf("expected GPUThrottled ReadySuspected, got %+v", ev3.ReadySuspected)
	}
	if ev3.UnhealthyWait != 20*time.Second {
		t.Fatalf("UnhealthyWait = %s, want 20s", ev3.UnhealthyWait)
	}
}

func TestL1ConditionRuleQuarantineSuspectedAndTrustedSourceBypass(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	transAt := now.Add(-5 * time.Minute)

	node := &corev1.Node{
		Name:   "gn-slow-1",
		Labels: map[string]string{testGPUPoolLabel: testPoolH100},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:               testGPUThrottledCond,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(transAt),
				Message:            "gpu0:hw_thermal_slowdown",
			}},
		},
	}
	healthyPeer := &corev1.Node{
		Name:   "gn-slow-2",
		Labels: map[string]string{testGPUPoolLabel: testPoolH100},
	}
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: "h100-slow",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority: 100,
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testGPUPoolLabel: testPoolH100},
			},
			ConditionRules: []nhv1alpha1.ConditionPolicyRule{
				{
					Type:            testXidCond,
					UnhealthyStatus: testStatusTrue,
					Action:          nhv1alpha1.ConditionActionUnhealthy,
					HoldDuration:    &metav1.Duration{Duration: 0},
				},
				{
					Type:            testGPUThrottledCond,
					UnhealthyStatus: testStatusTrue,
					Action:          nhv1alpha1.ConditionActionSuspected,
					HoldDuration:    &metav1.Duration{Duration: 3 * time.Minute},
					ReportReason:    testGPUThrottledCond,
				},
			},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(1)),
				MaxSuspectedPercent: new(int32(50)),
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks:          new(int32(2)),
				RequireDistinctNamespaces: new(true),
				TrustedSources:            []string{L1ConditionReportSource, StragglerDetectorReportSource},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: testSlowProfile,
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:         testSlowProfile,
					MatchReasons: []string{testGPUThrottledCond, testSlowReason},
					Image:        "registry.example.com/scclabs/nodehealth-diag:v1",
					Command:      []string{"/opt/diag/bin/diag-runner.sh"},
					Args:         []string{"--suite", testSlowProfile},
				}},
			},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(node, healthyPeer, pol).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		Build()

	store := NewStaticPolicyStore(ResolvedPolicy{})
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatalf("UpsertPolicy: %v", err)
	}
	store.ReindexNodes([]corev1.Node{*node, *healthyPeer})

	condRec := &NodeConditionReconciler{
		Client:   c,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	if _, err := condRec.Reconcile(context.Background(), ctrl.Request{Name: node.Name}); err != nil {
		t.Fatalf("NodeConditionReconciler.Reconcile: %v", err)
	}

	// Node must NOT receive permanent unhealthy taint from a QuarantineSuspected rule.
	var updatedNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: node.Name}, &updatedNode); err != nil {
		t.Fatalf("get node: %v", err)
	}
	if HasTaint(&updatedNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("QuarantineSuspected rule must not apply permanent unhealthy taint")
	}

	// A deterministic trusted Suspected NodeReport with a valid DNS-1123 name must be created.
	repName := L1ConditionReportName(node.Name, testGPUThrottledCond, transAt.Unix())
	if errs := validation.IsDNS1123Label(repName); len(errs) > 0 {
		t.Fatalf("L1ConditionReportName(%q) is not a valid DNS-1123 label: %v", repName, errs)
	}
	var rep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: repName}, &rep); err != nil {
		t.Fatalf("expected NodeReport %s created: %v", repName, err)
	}
	if rep.Spec.Source != L1ConditionReportSource || rep.Spec.Reason != testGPUThrottledCond || rep.Spec.Severity != nhv1alpha1.SeveritySuspected {
		t.Fatalf("unexpected NodeReport spec: %+v", rep.Spec)
	}

	// L2/L3 NodeReportReconciler must admit the single trusted report directly
	// into Diagnosing + suspected taint without waiting for MinDistinctTasks=2.
	repRec := &NodeReportReconciler{
		Client:   c,
		Scheme:   scheme,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	if _, err := repRec.Reconcile(context.Background(), ctrl.Request{Name: repName}); err != nil {
		t.Fatalf("NodeReportReconciler.Reconcile: %v", err)
	}

	if err := c.Get(context.Background(), types.NamespacedName{Name: node.Name}, &updatedNode); err != nil {
		t.Fatalf("re-get node: %v", err)
	}
	if !HasTaint(&updatedNode, DefaultSuspectedTaintKey) {
		t.Fatalf("expected suspected taint on node after trusted L1 report")
	}
	if HasTaint(&updatedNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("did not expect permanent unhealthy taint before L3 diagnostic completes")
	}

	if err := c.Get(context.Background(), types.NamespacedName{Name: repName}, &rep); err != nil {
		t.Fatalf("re-get report: %v", err)
	}
	if rep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || rep.Status.DistinctTasks != 1 {
		t.Fatalf("expected Diagnosing with DistinctTasks=1, got phase=%s distinctTasks=%d",
			rep.Status.Phase, rep.Status.DistinctTasks)
	}
}

func TestTrustedSourcesCannotBeSpoofedByTenantOrEventBridge(t *testing.T) {
	eff := ResolvedPolicy{
		MinDistinctTasks:          2,
		RequireDistinctNamespaces: true,
		TrustedSources:            []string{L1ConditionReportSource, StragglerDetectorReportSource},
	}

	// Legitimate infra report -> trusted.
	legit := &nhv1alpha1.NodeReport{
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Source:   StragglerDetectorReportSource,
			Reason:   testSlowReason,
		},
	}
	if !isTrustedInfraReport(legit, eff) {
		t.Fatal("expected direct nodehealth-straggler report to be trusted")
	}

	// Spoofed source via tenant-pod annotation -> MUST NOT be trusted.
	spoofTenant := legit.DeepCopy()
	spoofTenant.Annotations = map[string]string{EvidenceSourceAnnotation: evidenceSourceTenantPod}
	if isTrustedInfraReport(spoofTenant, eff) {
		t.Fatal("tenant-pod report must never bypass aggregation via trustedSources")
	}

	// Spoofed source via Event Bridge -> MUST NOT be trusted.
	spoofEvent := legit.DeepCopy()
	spoofEvent.Annotations = map[string]string{SourceEventAnnotation: "ml/ev-123"}
	if isTrustedInfraReport(spoofEvent, eff) {
		t.Fatal("event-bridged report must never bypass aggregation via trustedSources")
	}
}

func TestCompileMergedPolicyConditionsRejectsDuplicateType(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{})
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: "dup-cond-pol",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			UnhealthyConditions: []string{testGPUThrottledCond + "=" + testStatusTrue},
			ConditionRules: []nhv1alpha1.ConditionPolicyRule{{
				Type:            testGPUThrottledCond,
				UnhealthyStatus: testStatusTrue,
				Action:          nhv1alpha1.ConditionActionSuspected,
			}},
		},
	}
	if err := store.UpsertPolicy(pol); err == nil {
		t.Fatal("expected error when condition type appears in both unhealthyConditions and conditionRules")
	}
}
