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
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	testCPNode   = "cp-1"
	testCPReport = "cp-report"
	testPoolKey  = "pool"
	testAnonRep2 = "anon-2"
)

func TestControlPlaneNodeNeverQuarantinedByDefault(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	cp := makeNode(testCPNode, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	cp.Labels = map[string]string{controlPlaneRoleLabel: ""}
	rep := &nhv1alpha1.NodeReport{
		Name: testCPReport, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       testCPNode,
			Severity:       nhv1alpha1.SeverityConfirmed,
			SkipDiagnostic: true,
			Reason:         "SpoofedConfirmed",
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(cp, rep).
		Build()

	rules, err := ParseConditionRules([]string{testXidCond + "=True"})
	if err != nil {
		t.Fatal(err)
	}
	store := newTestPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		DefaultProfile:      DiagnosticProfileConfig{Image: testDiagImage},
	}, cp)
	condRec := &NodeConditionReconciler{
		Client:   c,
		Policies: store,
	}
	if _, err := condRec.Reconcile(context.Background(), ctrl.Request{Name: testCPNode}); err != nil {
		t.Fatal(err)
	}

	repRec := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	if _, err := repRec.Reconcile(context.Background(), ctrl.Request{Name: testCPReport}); err != nil {
		t.Fatal(err)
	}

	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testCPNode}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultUnhealthyTaintKey) || HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatalf("control-plane node must not be tainted, got %+v", gotNode.Spec.Taints)
	}

	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testCPReport}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
		t.Fatalf("expected report settled as Cleared for control-plane node, got %q", gotRep.Status.Phase)
	}
}

func TestOutOfPoolNodeReportBlocked(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	gpuNode := makeNode(testNode1)
	gpuNode.Labels = map[string]string{testPoolKey: testPoolGPU}
	cpuNode := makeNode(testCPUNode1)
	cpuNode.Labels = map[string]string{testPoolKey: testPoolCPU}
	rep := &nhv1alpha1.NodeReport{
		Name: "cpu-rep", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       testCPUNode1,
			Severity:       nhv1alpha1.SeverityConfirmed,
			SkipDiagnostic: true,
			Reason:         "OutOfPoolAttempt",
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(gpuNode, cpuNode, rep).
		Build()

	poolSel := labels.SelectorFromSet(labels.Set{testPoolKey: testPoolGPU})
	r := &NodeReportReconciler{
		Client: c,
		Scheme: s,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1, PoolSelector: poolSel},
		}, gpuNode, cpuNode),
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "cpu-rep"}); err != nil {
		t.Fatal(err)
	}
	var gotCPU corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testCPUNode1}, &gotCPU); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotCPU, DefaultUnhealthyTaintKey) || HasTaint(&gotCPU, DefaultSuspectedTaintKey) {
		t.Fatalf("out-of-pool node must not be quarantined, got %+v", gotCPU.Spec.Taints)
	}
}

func TestEmptyTaskRefCannotSpoofMultiTaskAggregation(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	rep1 := &nhv1alpha1.NodeReport{
		Name: "anon-1", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testNCCLReason},
	}
	rep2 := &nhv1alpha1.NodeReport{
		Name: testAnonRep2, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testNCCLReason},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, rep1, rep2).
		Build()

	r := &NodeReportReconciler{
		Client:       c,
		Scheme:       s,
		UseNodeIndex: true,
		Policies: newTestPolicyStore(ResolvedPolicy{
			MinDistinctTasks: 2,
			Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile:   DiagnosticProfileConfig{Image: testDiagImage},
		}, n1),
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testAnonRep2}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testAnonRep2}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhasePending || gotRep.Status.DistinctTasks != 1 {
		t.Fatalf("empty TaskRef reports must collapse to DistinctTasks=1/Pending, got phase=%q distinct=%d",
			gotRep.Status.Phase, gotRep.Status.DistinctTasks)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("node must not be tainted by anonymous empty-TaskRef reports, taints=%+v", gotNode.Spec.Taints)
	}
}

func TestCrossNodeDiagnosticJobBindingRejected(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n2 := makeNode(testNode2)
	// Simulate a failed Job bound to node1, while report claims node2.
	node1Job := &batchv1.Job{
		Name:        "diag-foreign",
		Namespace:   defaultDiagNamespace,
		Labels:      map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: testNode1},
		Annotations: map[string]string{NodeNameAnnotation: testNode1},
		Status:      batchv1.JobStatus{Failed: 1},
	}
	rep := &nhv1alpha1.NodeReport{
		Name: "tamper-rep", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode2,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testSlowReason,
		},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseDiagnosing,
			DiagnosticJob: defaultDiagNamespace + "/diag-foreign",
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n2, node1Job, rep).
		Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: defaultDiagNamespace,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
		}, n2),
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "tamper-rep"}); err != nil {
		t.Fatal(err)
	}
	var gotNode2 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode2}, &gotNode2); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode2, DefaultUnhealthyTaintKey) {
		t.Fatalf("foreign failed Job on %s must never escalate %s to unhealthy", testNode1, testNode2)
	}
}

func TestStaleCompletedJobWithOldUIDNotReused(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	staleJob := &batchv1.Job{
		Name:        DiagnosticJobName(testRep1),
		Namespace:   defaultDiagNamespace,
		Labels:      map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: testNode1},
		Annotations: map[string]string{NodeNameAnnotation: testNode1, ReportUIDAnnotation: "old-uid-111"},
		Status:      batchv1.JobStatus{Succeeded: 1},
	}
	rep := &nhv1alpha1.NodeReport{
		Name:              testRep1,
		UID:               types.UID("new-uid-222"),
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testSlowReason,
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, staleJob, rep).
		Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: defaultDiagNamespace,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
		}, n1),
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		t.Fatalf("expected new UID job launched (Diagnosing), got phase=%q", gotRep.Status.Phase)
	}
	if gotRep.Status.DiagnosticJob == defaultDiagNamespace+"/"+DiagnosticJobName(testRep1) {
		t.Fatalf("must not attach to stale completed job %s", gotRep.Status.DiagnosticJob)
	}
}

func TestDiagnosticJobSecurityContextAndLongNames(t *testing.T) {
	longNode := strings.Repeat("gpu-worker-", 8) + "01" // >80 chars
	longReport := strings.Repeat("report-long-name-", 5) + "01"
	rep := &nhv1alpha1.NodeReport{
		Name: longReport, UID: types.UID("uid-12345"),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: longNode, Reason: testNCCLReason},
	}
	r := &NodeReportReconciler{}
	job := r.buildDiagnosticJob(rep, defaultDiagNamespace, DiagnosticJobName(longReport), DiagnosticProfileConfig{Image: testDiagImage})

	for k, v := range job.Labels {
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			t.Fatalf("label %s=%q invalid: %v", k, v, errs)
		}
	}
	if job.Annotations[NodeNameAnnotation] != longNode {
		t.Fatalf("expected full nodeName preserved in annotation, got %q", job.Annotations[NodeNameAnnotation])
	}
	podSpec := job.Spec.Template.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Fatal("diagnostic pod must disable AutomountServiceAccountToken")
	}
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.SeccompProfile == nil ||
		podSpec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("expected RuntimeDefault seccompProfile, got %+v", podSpec.SecurityContext)
	}
	cSec := podSpec.Containers[0].SecurityContext
	if cSec == nil || cSec.AllowPrivilegeEscalation == nil || *cSec.AllowPrivilegeEscalation {
		t.Fatalf("expected AllowPrivilegeEscalation=false, got %+v", cSec)
	}
	if cSec.Capabilities == nil || !slices.Contains(cSec.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Fatalf("expected Capabilities.Drop=[ALL], got %+v", cSec.Capabilities)
	}
}

func TestPoolTrackerPreventsConcurrentBudgetBypass(t *testing.T) {
	nodes := make([]client.Object, 20)
	tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	for i := range 20 {
		n := makeNode(fmt.Sprintf("gn-%02d", i))
		nodes[i] = n
		tracker.UpdateNode(n)
	}
	budget := QuarantineBudget{
		MaxUnhealthyPercent: 5, // 5% of 20 = 1 node max
		MinAllowed:          1,
		Tracker:             tracker,
	}

	// Simulate 20 concurrent workers racing BEFORE any informer update arrives.
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ok, _, err := budget.CanQuarantine(nodes[idx].(*corev1.Node))
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}
			if ok {
				allowed.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if got := allowed.Load(); got != 1 {
		t.Fatalf("expected exactly 1 concurrent reservation allowed under 5%% of 20 budget, got %d", got)
	}

	// Releasing reservation frees the slot.
	for i := range 20 {
		budget.ReleaseReservation(nodes[i].GetName())
	}
	ok, _, err := budget.CanQuarantine(nodes[0].(*corev1.Node))
	if err != nil || !ok {
		t.Fatalf("expected reservation allowed after release, ok=%v err=%v", ok, err)
	}
}

func TestTransformNodeForCacheAndPredicates(t *testing.T) {
	nodes := makeHeavyNodes(1)
	rawNode := nodes[0].(*corev1.Node)
	transformedObj, err := TransformNodeForCache(rawNode.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	tn := transformedObj.(*corev1.Node)
	if len(tn.ManagedFields) != 0 || len(tn.Annotations) != 0 || len(tn.Status.Images) != 0 || len(tn.Status.Addresses) != 0 {
		t.Fatalf("expected heavy fields stripped, got managed=%d ann=%d imgs=%d addr=%d",
			len(tn.ManagedFields), len(tn.Annotations), len(tn.Status.Images), len(tn.Status.Addresses))
	}
	if len(tn.Spec.Taints) != 1 || len(tn.Status.Conditions) != len(rawNode.Status.Conditions) {
		t.Fatalf("expected taints and conditions preserved, taints=%d conds=%d", len(tn.Spec.Taints), len(tn.Status.Conditions))
	}
	for _, c := range tn.Status.Conditions {
		if c.Message != "" || c.Reason != "" {
			t.Fatalf("expected condition message/reason stripped, got %+v", c)
		}
	}

	// Predicate must drop heartbeat-only updates and allow condition status flips.
	rules, _ := ParseConditionRules([]string{testXidCond + "=True"})
	r := &NodeConditionReconciler{Policies: NewStaticPolicyStore(ResolvedPolicy{UnhealthyConditions: rules})}
	pred := r.EventPredicate()

	oldN := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionFalse, Message: "ok"})
	heartbeatN := oldN.DeepCopy()
	heartbeatN.Status.Conditions[1].LastHeartbeatTime = metav1.Now()
	heartbeatN.Status.Conditions[1].Message = "still ok"
	if pred.Update(event.UpdateEvent{ObjectOld: oldN, ObjectNew: heartbeatN}) {
		t.Fatal("predicate must drop heartbeat-only Node updates")
	}

	faultyN := oldN.DeepCopy()
	faultyN.Status.Conditions[1].Status = corev1.ConditionTrue
	if !pred.Update(event.UpdateEvent{ObjectOld: oldN, ObjectNew: faultyN}) {
		t.Fatal("predicate must pass unhealthy NodeCondition transitions")
	}

	// NodeReportReconciler.EventPredicate must drop pure status updates without generation change.
	repPred := (&NodeReportReconciler{}).EventPredicate()
	oldRep := &nhv1alpha1.NodeReport{Name: testRep1, Generation: 1}
	newRep := oldRep.DeepCopy()
	newRep.Status.Message = "still waiting"
	if repPred.Update(event.UpdateEvent{ObjectOld: oldRep, ObjectNew: newRep}) {
		t.Fatal("NodeReportReconciler.EventPredicate must drop status-only self-updates")
	}
}
