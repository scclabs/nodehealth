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
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

const (
	testNode1               = "gn-1"
	testNode2               = "gn-2"
	testNode3               = "gn-3"
	testGPUNode1            = "gpu-1"
	testCPUNode1            = "cpu-1"
	testPoolGPU             = "gpu"
	testPoolCPU             = "cpu"
	testPoolH100            = "h100"
	testPoolA100            = "a100"
	testPoolH100Name        = "h100-pool"
	testPoolA100Name        = "a100-pool"
	testPoolServing         = "serving"
	testNodeH1001           = "h100-1"
	testNodeInfer01         = "infer-01"
	testAccelAMD            = "amd.com/gpu"
	testMemLimit2Gi         = "2Gi"
	testTmpVolName          = "tmp"
	testXidCond             = "GPUXidError"
	testXidTrueCond         = "GPUXidError=True"
	testGPUHealthyFalseCond = "GPUHealthy=False"
	testRep1                = "rep-1"
	testRep2                = "rep-2"
	testRep3                = "rep-3"
	testDiagImage           = "busybox:1.36"
	testNCCLReason          = "NCCLTimeout"
	testSlowReason          = "SlowNode"
	testJobNameLabel        = "job-name"
	testAvgBusBandwidth     = "avg-bus-bandwidth"
	testPolicyBHigh         = "b-high"
	testProfileNCCLAllRed   = "nccl-allreduce"
	testKindDaemonSet       = "DaemonSet"
	testShmSize4Gi          = "4Gi"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := nhv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func makeNode(name string, conds ...corev1.NodeCondition) *corev1.Node {
	all := append([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}, conds...)
	return &corev1.Node{
		Name:   name,
		Status: corev1.NodeStatus{Conditions: all},
	}
}

func newTestPolicyStore(defaults ResolvedPolicy, nodes ...*corev1.Node) *PolicyStore {
	store := NewStaticPolicyStore(defaults)
	for _, n := range nodes {
		store.UpdateNode(n)
	}
	return store
}

func TestParseConditionRulesStrict(t *testing.T) {
	rules, err := ParseConditionRules([]string{testXidCond, testGPUHealthyFalseCond, "RDMADown=True"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rules) != 3 || rules[0].UnhealthyStatus != corev1.ConditionTrue || rules[1].UnhealthyStatus != corev1.ConditionFalse {
		t.Fatalf("unexpected rules: %+v", rules)
	}
	if _, err := ParseConditionRules([]string{"GPUHealthy=Nope"}); err == nil {
		t.Fatal("expected error for invalid status")
	}
}

func TestDiagnosticJobNameHashesLongPrefixWithoutCollision(t *testing.T) {
	prefix := strings.Repeat("traintask-llama-70b-pretrain-round-1-", 2)
	nameA := DiagnosticJobName(prefix + "node-01")
	nameB := DiagnosticJobName(prefix + "node-02")
	if len(nameA) > 63 || len(nameB) > 63 {
		t.Fatalf("job names exceed 63 chars: %d vs %d", len(nameA), len(nameB))
	}
	if nameA == nameB {
		t.Fatalf("expected distinct truncated names, both got %q", nameA)
	}
}

func TestParseDiagnosticMetricJSONAndNCCL(t *testing.T) {
	ms := ParseAllDiagnosticMetrics("noise\n# Avg bus bandwidth    : 192.40 \n")
	if len(ms) != 1 || ms[0].Name != testAvgBusBandwidth || ms[0].Value != "192.4" || ms[0].Unit != "GB/s" {
		t.Fatalf("unexpected NCCL parse result: %+v", ms)
	}
	mjs := ParseAllDiagnosticMetrics(`{"metric":{"name":"ib-bw","value":380.5,"unit":"Gb/s"}}`)
	if len(mjs) != 1 || mjs[0].Name != "ib-bw" || mjs[0].Value != "380.5" || mjs[0].Unit != "Gb/s" {
		t.Fatalf("unexpected JSON parse result: %+v", mjs)
	}
}

func TestQuarantineBudgetCeilingWithZeroMinAllowedAndNilTrackerFailsClosed(t *testing.T) {
	n1, n2, n3 := makeNode(testNode1), makeNode(testNode2), makeNode(testNode3)
	tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	tracker.UpdateNode(n1)
	tracker.UpdateNode(n2)
	tracker.UpdateNode(n3)
	budget := QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 0, Tracker: tracker}
	ok, reason, err := budget.CanQuarantine(n1)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("expected 5%% ceiling on 3-node pool to allow 1 quarantine, blocked: %s", reason)
	}

	// Nil tracker must fail closed instead of scanning cluster Nodes.
	nilBudget := QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1}
	if allowed, _, err := nilBudget.CanQuarantine(n2); err == nil || allowed {
		t.Fatalf("expected nil Tracker to fail closed with error, got allowed=%v err=%v", allowed, err)
	}
}

func TestNodeConditionReconcilerQuarantinesAndRequeuesOnBudget(t *testing.T) {
	s := testScheme(t)
	n1 := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	n2 := makeNode(testNode2, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	n3 := makeNode(testNode3)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(n1, n2, n3).Build()

	rules, err := ParseConditionRules([]string{testXidCond + "=True"})
	if err != nil {
		t.Fatal(err)
	}
	store := newTestPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		AutoClearHealthy:    true,
	}, n1, n2, n3)
	r := &NodeConditionReconciler{
		Client:   c,
		Policies: store,
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	var got1 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got1); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&got1, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected %s taint on %s", DefaultUnhealthyTaintKey, testNode1)
	}

	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode2})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected positive RequeueAfter when blocked by budget, got %+v", res)
	}
	var got2 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode2}, &got2); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got2, DefaultUnhealthyTaintKey) {
		t.Fatalf("%s should be blocked by quarantine budget", testNode2)
	}

	got1.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), &got1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got1); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got1, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected taint cleared on recovered %s", testNode1)
	}
}

func TestNodeReportAggregationUsesIndexAndNodeAffinity(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	n2 := makeNode(testNode2)
	rep1 := &nhv1alpha1.NodeReport{
		Name: testRep1, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ns/task-a",
			Reason:   testNCCLReason,
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, n2, rep1).
		Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		UseNodeIndex:        true,
		DiagnosticNamespace: defaultDiagNamespace,
		Policies: newTestPolicyStore(ResolvedPolicy{
			MinDistinctTasks:  2,
			AggregationWindow: 30 * time.Minute,
			Budget:            QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:          testDiagImage,
				Command:        []string{"echo ok"},
				GPUCount:       8,
				MinMetricValue: 150,
			},
		}, n1, n2),
		LogReader: func(_ context.Context, _, _, _ string) (string, error) {
			return `# Avg bus bandwidth    : 185.50`, nil
		},
		Now: func() time.Time { return now },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatal(err)
	}
	var gotRep1 nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep1); err != nil {
		t.Fatal(err)
	}
	if gotRep1.Status.Phase != nhv1alpha1.ReportPhasePending || gotRep1.Status.DistinctTasks != 1 {
		t.Fatalf("phase=%q distinct=%d, want Pending/1", gotRep1.Status.Phase, gotRep1.Status.DistinctTasks)
	}

	rep2 := &nhv1alpha1.NodeReport{
		Name: testRep2, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ns/task-b",
			Reason:   testNCCLReason,
		},
	}
	if err := c.Create(context.Background(), rep2); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatal(err)
	}

	var jobs batchv1.JobList
	if err := c.List(context.Background(), &jobs, client.InNamespace(defaultDiagNamespace)); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("expected 1 deduplicated diagnostic Job for %s, got %d", testNode1, len(jobs.Items))
	}

	// Verify Job uses scheduler-queued NodeAffinity rather than direct PodSpec.NodeName.
	podSpec := jobs.Items[0].Spec.Template.Spec
	if podSpec.NodeName != "" {
		t.Fatalf("diagnostic Pod must not bypass kube-scheduler via NodeName=%q", podSpec.NodeName)
	}
	if podSpec.Affinity == nil || podSpec.Affinity.NodeAffinity == nil ||
		podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatal("diagnostic Pod must set required NodeAffinity")
	}
	terms := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) != 1 || terms[0].MatchExpressions[0].Values[0] != testNode1 {
		t.Fatalf("unexpected NodeAffinity terms: %+v", terms)
	}

	diagPod := &corev1.Pod{
		Name:      "diag-rep-2-pod",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{ManagedByLabel: ManagedByValue, testJobNameLabel: jobs.Items[0].Name},
	}
	if err := c.Create(context.Background(), diagPod); err != nil {
		t.Fatal(err)
	}
	jobs.Items[0].Status.Succeeded = 1
	if err := c.Status().Update(context.Background(), &jobs.Items[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{testRep1, testRep2} {
		var rep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &rep); err != nil {
			t.Fatal(err)
		}
		if rep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("report %s phase = %q, want Cleared", name, rep.Status.Phase)
		}
		if controllerutil.ContainsFinalizer(&rep, ReportFinalizer) {
			t.Fatalf("report %s still holds finalizer after terminal phase", name)
		}
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected cleared node to have no quarantine taints, got %+v", gotNode.Spec.Taints)
	}
}

func TestSuspectedWithoutDiagnosticImageDoesNotQuarantine(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	rep1 := &nhv1alpha1.NodeReport{
		Name: testRep1, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			Reason:   testNCCLReason,
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, rep1).
		Build()

	r := &NodeReportReconciler{
		Client: c,
		Scheme: s,
		Policies: newTestPolicyStore(ResolvedPolicy{
			MinDistinctTasks: 1,
			Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}, n1),
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatal(err)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultUnhealthyTaintKey) || HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatalf("suspected report with empty DiagnosticImage must not quarantine node, taints=%+v", gotNode.Spec.Taints)
	}
}

func TestDeletingDiagnosingReportCleansSuspectedTaint(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	EnsureTaint(n1, DefaultSuspectedTaintKey, TaintValueTrue)
	delTime := metav1.NewTime(now)
	rep := &nhv1alpha1.NodeReport{
		Name:              testRep1,
		Finalizers:        []string{ReportFinalizer},
		DeletionTimestamp: &delTime,
		Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testSlowReason},
		Status:            nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, rep).
		Build()

	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: newTestPolicyStore(ResolvedPolicy{}, n1),
		Now:      func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatal(err)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatalf("expected suspected taint removed when diagnosing report deleted, taints=%+v", gotNode.Spec.Taints)
	}
}

func TestAlreadyUnhealthyNodeNeverMarkedCleared(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n2 := makeNode(testNode2)
	EnsureTaint(n2, DefaultUnhealthyTaintKey, TaintValueTrue)
	rep3 := &nhv1alpha1.NodeReport{
		Name: testRep3, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode2, Severity: nhv1alpha1.SeveritySuspected, Reason: testSlowReason},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n2, rep3).
		Build()

	r := &NodeReportReconciler{
		Client: c,
		Scheme: s,
		Policies: newTestPolicyStore(ResolvedPolicy{
			DefaultProfile: DiagnosticProfileConfig{Image: testDiagImage},
		}, n2),
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
		t.Fatal(err)
	}
	var got nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep3}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
		t.Fatalf("phase = %q, want ConfirmedUnhealthy when node already holds permanent taint", got.Status.Phase)
	}
}

func TestNodeReportBelowThresholdEscalates(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n2 := makeNode(testNode2)
	rep3 := &nhv1alpha1.NodeReport{
		Name: testRep3, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode2,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   testSlowReason,
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n2, rep3).
		Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: defaultDiagNamespace,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:          testDiagImage,
				Command:        []string{"echo ok"},
				MinMetricValue: 150,
			},
		}, n2),
		LogReader: func(_ context.Context, _, _, _ string) (string, error) {
			return `# Avg bus bandwidth    : 42.10`, nil
		},
		Now: func() time.Time { return now },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
		t.Fatal(err)
	}
	var job3 batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: "diag-" + testRep3}, &job3); err != nil {
		t.Fatal(err)
	}
	pod3 := &corev1.Pod{
		Name:      "diag-rep-3-pod",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{ManagedByLabel: ManagedByValue, testJobNameLabel: "diag-" + testRep3},
	}
	if err := c.Create(context.Background(), pod3); err != nil {
		t.Fatal(err)
	}
	job3.Status.Succeeded = 1
	if err := c.Status().Update(context.Background(), &job3); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep3}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
		t.Fatalf("phase = %q, want ConfirmedUnhealthy", gotRep.Status.Phase)
	}
	var got2 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode2}, &got2); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got2, DefaultSuspectedTaintKey) || !HasTaint(&got2, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected %s escalated to permanent unhealthy taint, got %+v", testNode2, got2.Spec.Taints)
	}
}

func TestCollectorEmitsQuarantinedAndReportGauges(t *testing.T) {
	n1 := makeNode(testNode1)
	EnsureTaint(n1, DefaultUnhealthyTaintKey, TaintValueTrue)
	n2 := makeNode(testNode2)
	EnsureTaint(n2, DefaultSuspectedTaintKey, TaintValueTrue)
	rep := &nhv1alpha1.NodeReport{
		Name:   testRep1,
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: testNode2, Reason: testNCCLReason},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	}
	poolTracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	poolTracker.UpdateNode(n1)
	poolTracker.UpdateNode(n2)
	repTracker := NewReportTracker()
	repTracker.UpdateReport(rep)

	reg := prometheus.NewRegistry()
	reg.MustRegister(&metrics.Collector{
		NodeStats:   poolTracker,
		ReportStats: repTracker,
	})
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(mfs) != 10 {
		t.Fatalf("expected 10 metric families (4 global + 3 per-pool + 3 runtime gauges), got %d", len(mfs))
	}
}

func TestDeletingReportKeepsFinalizerOnTransientNodeGetError(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	EnsureTaint(n1, DefaultSuspectedTaintKey, TaintValueTrue)
	delTime := metav1.NewTime(now)
	rep := &nhv1alpha1.NodeReport{
		Name:              testRep1,
		Finalizers:        []string{ReportFinalizer},
		DeletionTimestamp: &delTime,
		Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testSlowReason},
		Status:            nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	}
	failNodeGet := true
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, rep).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, isNode := obj.(*corev1.Node); isNode && failNodeGet {
					return errors.New("transient apiserver timeout")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: newTestPolicyStore(ResolvedPolicy{}, n1),
		Now:      func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err == nil {
		t.Fatal("expected transient node Get error to be returned so finalizer is retained")
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(&gotRep, ReportFinalizer) {
		t.Fatal("expected finalizer retained after transient node Get error")
	}

	failNodeGet = false
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatalf("expected retry to succeed after transient error cleared: %v", err)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatalf("expected suspected taint removed on retry, taints=%+v", gotNode.Spec.Taints)
	}
}

func TestDiagnosticLogReadErrorRetriesInsteadOfQuarantining(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	EnsureTaint(n1, DefaultSuspectedTaintKey, TaintValueTrue)
	jobName := DiagnosticJobName(testRep1)
	job := &batchv1.Job{
		Name:        jobName,
		Namespace:   defaultDiagNamespace,
		Labels:      map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: testNode1},
		Annotations: map[string]string{NodeNameAnnotation: testNode1},
		Status:      batchv1.JobStatus{Succeeded: 1},
	}
	pod := &corev1.Pod{
		Name:      "diag-rep-1-pod",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{ManagedByLabel: ManagedByValue, testJobNameLabel: jobName},
	}
	rep := &nhv1alpha1.NodeReport{
		Name:              testRep1,
		CreationTimestamp: metav1.NewTime(now),
		Finalizers:        []string{ReportFinalizer},
		Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeverityConfirmed, Reason: testSlowReason},
		Status:            nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing, DiagnosticJob: defaultDiagNamespace + "/" + jobName},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, job, pod, rep).
		Build()

	failLogs := true
	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: defaultDiagNamespace,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image:          testDiagImage,
				MinMetricValue: 150,
			},
		}, n1),
		LogReader: func(_ context.Context, _, _, _ string) (string, error) {
			if failLogs {
				return "", errors.New("kubelet log stream timeout")
			}
			return `# Avg bus bandwidth : 190.0`, nil
		},
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err == nil {
		t.Fatal("expected transient LogReader error to trigger retry instead of quarantining node")
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("healthy node must not be permanently quarantined on transient log error: %+v", gotNode.Spec.Taints)
	}

	failLogs = false
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatalf("expected retry to clear node after log read succeeds: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected node cleared on retry, taints=%+v", gotNode.Spec.Taints)
	}
}
