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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

func readBudgetBlockByLayerCounter(t *testing.T, layer, scope string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.BudgetBlocksByLayerTotal.WithLabelValues(layer, scope).Write(&m); err != nil {
		t.Fatalf("read BudgetBlocksByLayerTotal(%s, %s): %v", layer, scope, err)
	}
	return m.GetCounter().GetValue()
}

func TestSuspectedBudgetLimitMath(t *testing.T) {
	cases := []struct {
		name       string
		total      int
		totalLimit int
		maxSusPct  int
		maxSusMin  int
		wantLimit  int
		wantCapped bool
	}{
		{"unset shares total budget", 32, 4, -1, 0, 4, false},
		{"32-node pool 10pct total / 5pct suspected", 32, 4, 5, 0, 2, true},
		{"32-node pool fixed 2 suspected", 32, 4, 0, 2, 2, true},
		{"32-node pool fixed 1 suspected", 32, 4, 0, 1, 1, true},
		{"freeze suspected completely", 32, 4, 0, 0, 0, true},
		{"total frozen overrides suspected", 32, 0, 5, 2, 0, true},
		{"total frozen with unset suspected", 32, 0, -1, 0, 0, false},
		{"clamped to total limit when raw exceeds total", 32, 4, 50, 0, 4, true},
		{"explicit 100pct shares total limit", 32, 4, 100, 0, 4, true},
		{"small 3-node pool 2 total / fixed 1 suspected", 3, 2, 0, 1, 1, true},
		{"small 3-node pool 1 total / 0 suspected", 3, 1, 0, 0, 0, true},
		{"large 1000-node pool 50 total / 2pct suspected", 1000, 50, 2, 1, 20, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, capped := SuspectedBudgetLimit(tc.total, tc.totalLimit, tc.maxSusPct, tc.maxSusMin)
			if got != tc.wantLimit || capped != tc.wantCapped {
				t.Fatalf("SuspectedBudgetLimit(%d, %d, %d, %d) = (%d, %v), want (%d, %v)",
					tc.total, tc.totalLimit, tc.maxSusPct, tc.maxSusMin, got, capped, tc.wantLimit, tc.wantCapped)
			}
		})
	}
}

func make32NodePool() []*corev1.Node {
	nodes := make([]*corev1.Node, 32)
	for i := range nodes {
		nodes[i] = makeNode(fmt.Sprintf("gpu-pool-%02d", i))
	}
	return nodes
}

func mustGetNode(t *testing.T, ctx context.Context, c client.Client, name string) *corev1.Node {
	t.Helper()
	var n corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: name}, &n); err != nil {
		t.Fatalf("get node %s: %v", name, err)
	}
	return &n
}

func injectL1ConditionAndReconcile(
	t *testing.T,
	ctx context.Context,
	c client.Client,
	condRec *NodeConditionReconciler,
	nodeName string,
) (ctrl.Result, *corev1.Node) {
	t.Helper()
	n := mustGetNode(t, ctx, c, nodeName)
	n.Status.Conditions = []corev1.NodeCondition{{Type: testXidCond, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(ctx, n); err != nil {
		t.Fatalf("update node %s condition: %v", nodeName, err)
	}
	res, err := condRec.Reconcile(ctx, ctrl.Request{Name: nodeName})
	if err != nil {
		t.Fatalf("L1 reconcile on node %s: %v", nodeName, err)
	}
	return res, mustGetNode(t, ctx, c, nodeName)
}

func TestSuspectedBudgetReservesHeadroomForL1AndEnforcesTotalCap(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 15, 0, 0, 0, time.UTC)

	// 32-node pool: 10% total -> limit 4; 5% suspected -> limit 2 (2 slots reserved for L1/confirmed).
	nodes := make32NodePool()
	objs := make([]client.Object, 0, 38)
	for _, n := range nodes {
		objs = append(objs, n)
	}

	// Create 3 pairs of distinct-task Suspected reports targeting nodes 0, 1, 2.
	repNames := make([]string, 0, 3)
	for i := range 3 {
		for j := range 2 {
			rep := &nhv1alpha1.NodeReport{
				Name:              fmt.Sprintf("sus-n%d-t%d", i, j),
				CreationTimestamp: metav1.NewTime(now),
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: nodes[i].Name,
					Severity: nhv1alpha1.SeveritySuspected,
					TaskRef:  fmt.Sprintf("ml/task-%d-%d", i, j),
					Reason:   testNCCLReason,
				},
			}
			objs = append(objs, rep)
			if j == 1 {
				repNames = append(repNames, rep.Name)
			}
		}
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		Build()

	condRules, err := ParseConditionRules([]string{testXidTrueCond})
	if err != nil {
		t.Fatal(err)
	}
	defaults := ResolvedPolicy{
		UnhealthyConditions: condRules,
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 10,
			MinAllowed:          1,
			MaxSuspectedPercent: new(5),
			MaxSuspectedMin:     0,
		},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		DefaultProfile:    DiagnosticProfileConfig{Image: testDiagImage},
	}
	store := newTestPolicyStore(defaults, nodes...)

	repRec := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	condRec := &NodeConditionReconciler{
		Client:   c,
		Policies: store,
		Now:      func() time.Time { return now },
	}

	ctx := context.Background()

	// Nodes 0 and 1 acquire the 2 suspected slots.
	for i := range 2 {
		if _, err := repRec.Reconcile(ctx, ctrl.Request{Name: repNames[i]}); err != nil {
			t.Fatalf("reconcile suspected report %d: %v", i, err)
		}
		n := mustGetNode(t, ctx, c, nodes[i].Name)
		if !HasTaint(n, DefaultSuspectedTaintKey) {
			t.Fatalf("expected node %s to receive suspected taint", n.Name)
		}
		store.UpdateNode(n)
	}

	// Node 2 hits the suspected sub-cap (2/2) -> BlockedByBudget with scope="suspected".
	beforeTotalBlocks := readBudgetBlocksCounter(t)
	beforeL2SusBlocks := readBudgetBlockByLayerCounter(t, "L2", budgetBlockScopeSuspected)
	res, err := repRec.Reconcile(ctx, ctrl.Request{Name: repNames[2]})
	if err != nil {
		t.Fatalf("reconcile 3rd suspected report: %v", err)
	}
	if res.RequeueAfter != budgetRetryRequeue {
		t.Fatalf("expected RequeueAfter=%s on suspected budget block, got %s", budgetRetryRequeue, res.RequeueAfter)
	}
	if delta := readBudgetBlocksCounter(t) - beforeTotalBlocks; delta != 1 {
		t.Fatalf("BudgetBlocksTotal delta = %v, want 1", delta)
	}
	if delta := readBudgetBlockByLayerCounter(t, "L2", budgetBlockScopeSuspected) - beforeL2SusBlocks; delta != 1 {
		t.Fatalf("BudgetBlocksByLayerTotal{L2,suspected} delta = %v, want 1", delta)
	}
	var gotRep2 nhv1alpha1.NodeReport
	if err := c.Get(ctx, types.NamespacedName{Name: repNames[2]}, &gotRep2); err != nil {
		t.Fatal(err)
	}
	if gotRep2.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget ||
		!strings.Contains(gotRep2.Status.Message, "suspected quarantine budget reached") {
		t.Fatalf("unexpected 3rd suspected report status: %+v", gotRep2.Status)
	}
	if HasTaint(mustGetNode(t, ctx, c, nodes[2].Name), DefaultSuspectedTaintKey) {
		t.Fatal("node 2 must not be tainted when suspected sub-cap is reached")
	}

	// Nodes 3 and 4 hit L1 deterministic GPUXidError -> BOTH MUST BE QUARANTINED using the 2 reserved slots!
	for _, idx := range []int{3, 4} {
		_, n := injectL1ConditionAndReconcile(t, ctx, c, condRec, nodes[idx].Name)
		if !HasTaint(n, DefaultUnhealthyTaintKey) {
			t.Fatalf("expected L1 node %s to be quarantined using reserved headroom", n.Name)
		}
		store.UpdateNode(n)
	}

	// Node 5 hits L1 GPUXidError -> total budget 4/4 is now full -> MUST BE BLOCKED with scope="total"!
	beforeL1TotBlocks := readBudgetBlockByLayerCounter(t, "L1", budgetBlockScopeTotal)
	res, n5 := injectL1ConditionAndReconcile(t, ctx, c, condRec, nodes[5].Name)
	if res.RequeueAfter != budgetRetryRequeue {
		t.Fatalf("expected RequeueAfter=%s on L1 total budget block, got %s", budgetRetryRequeue, res.RequeueAfter)
	}
	if delta := readBudgetBlockByLayerCounter(t, "L1", budgetBlockScopeTotal) - beforeL1TotBlocks; delta != 1 {
		t.Fatalf("BudgetBlocksByLayerTotal{L1,total} delta = %v, want 1", delta)
	}
	if HasTaint(n5, DefaultUnhealthyTaintKey) {
		t.Fatal("L1 must not bypass overall total blast-radius budget (4/4)")
	}
}

func TestSuspectedEscalationFreesSuspectedQuota(t *testing.T) {
	// 32-node pool: totalLimit=4, suspectedLimit=2.
	nodes := make32NodePool()
	tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	tracker.SetBudgetParams(10, 1)
	tracker.SetSuspectedBudgetParams(5, 0)
	for _, n := range nodes {
		tracker.UpdateNode(n)
	}
	budget := QuarantineBudget{
		MaxUnhealthyPercent: 10,
		MinAllowed:          1,
		MaxSuspectedPercent: new(5),
		MaxSuspectedMin:     0,
		Tracker:             tracker,
	}

	// Mark nodes 0 and 1 as suspected -> suspected cap (2/2) full.
	for i := range 2 {
		EnsureTaint(nodes[i], DefaultSuspectedTaintKey, TaintValueTrue)
		tracker.UpdateNode(nodes[i])
	}
	if ok, _, err := budget.CanQuarantineFor(nodes[2], QuarantineTierSuspected); err != nil || ok {
		t.Fatalf("expected node 2 blocked at suspected cap, got ok=%v err=%v", ok, err)
	}

	// Escalate node 0 from suspected -> unhealthy (already quarantined, no new slot needed).
	if ok, _, err := budget.CanQuarantineFor(nodes[0], QuarantineTierUnhealthy); err != nil || !ok {
		t.Fatalf("expected already-suspected node 0 allowed to escalate, got ok=%v err=%v", ok, err)
	}
	RemoveTaint(nodes[0], DefaultSuspectedTaintKey)
	EnsureTaint(nodes[0], DefaultUnhealthyTaintKey, TaintValueTrue)
	tracker.UpdateNode(nodes[0])

	// Now unhealthy=1, suspected=1, total=2 -> 1 suspected slot is freed, so node 2 is allowed!
	if ok, reason, err := budget.CanQuarantineFor(nodes[2], QuarantineTierSuspected); err != nil || !ok {
		t.Fatalf("expected node 2 allowed after node 0 escalated, got ok=%v reason=%q err=%v", ok, reason, err)
	}
}

func TestConfirmedReportsAndPatrolUseUnhealthyTierWhenSuspectedFrozen(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)

	// 32-node pool: totalLimit=4, suspectedLimit=0 (L2 Suspected frozen, Confirmed/Patrol/L1 allowed).
	nodes := make32NodePool()
	objs := make([]client.Object, 0, 38)
	for _, n := range nodes {
		objs = append(objs, n)
	}

	susRep1 := &nhv1alpha1.NodeReport{
		Name: "frozen-sus-1", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: nodes[0].Name, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ml/a", Reason: testNCCLReason},
	}
	susRep2 := &nhv1alpha1.NodeReport{
		Name: "frozen-sus-2", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: nodes[0].Name, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ml/b", Reason: testNCCLReason},
	}
	confSkipRep := &nhv1alpha1.NodeReport{
		Name: "confirmed-skip", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: nodes[1].Name, Severity: nhv1alpha1.SeverityConfirmed, SkipDiagnostic: true, Reason: "HardwareFault"},
	}
	confDiagRep := &nhv1alpha1.NodeReport{
		Name: "confirmed-diag", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: nodes[2].Name, Severity: nhv1alpha1.SeverityConfirmed, SkipDiagnostic: false, Reason: "HardwareFault"},
	}
	patrolRep := &nhv1alpha1.NodeReport{
		Name: "patrol-fail-unhealthy-tier", CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{NodeName: nodes[3].Name, Action: nhv1alpha1.ActionPatrol, Reason: testPatrolReason},
	}
	objs = append(objs, susRep1, susRep2, confSkipRep, confDiagRep, patrolRep)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		Build()

	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 10,
			MinAllowed:          1,
			MaxSuspectedPercent: new(0),
			MaxSuspectedMin:     0,
		},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		DefaultProfile:    DiagnosticProfileConfig{Image: testDiagImage},
	}
	store := newTestPolicyStore(defaults, nodes...)
	r := &NodeReportReconciler{
		Client:   c,
		Scheme:   s,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	ctx := context.Background()

	// 1. Suspected report is blocked by suspected sub-cap (0).
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: susRep2.Name}); err != nil {
		t.Fatal(err)
	}
	var gotSus nhv1alpha1.NodeReport
	if err := c.Get(ctx, types.NamespacedName{Name: susRep2.Name}, &gotSus); err != nil {
		t.Fatal(err)
	}
	if gotSus.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget {
		t.Fatalf("expected Suspected report blocked when maxSuspected=0, got %s", gotSus.Status.Phase)
	}

	// 2. Confirmed + SkipDiagnostic succeeds using unhealthy tier.
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: confSkipRep.Name}); err != nil {
		t.Fatal(err)
	}
	var n1 corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: nodes[1].Name}, &n1); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&n1, DefaultUnhealthyTaintKey) {
		t.Fatal("expected Confirmed+SkipDiagnostic to bypass suspected sub-cap and apply unhealthy taint")
	}
	store.UpdateNode(&n1)

	// 3. Confirmed (without SkipDiagnostic) also succeeds using unhealthy tier.
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: confDiagRep.Name}); err != nil {
		t.Fatal(err)
	}
	var n2 corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: nodes[2].Name}, &n2); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&n2, DefaultSuspectedTaintKey) {
		t.Fatal("expected Confirmed report (with diagnostic) to proceed despite suspected sub-cap=0")
	}
	store.UpdateNode(&n2)

	// 4. Patrol failure escalates to unhealthy using unhealthy tier.
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: patrolRep.Name}); err != nil {
		t.Fatal(err)
	}
	var gotPatrol nhv1alpha1.NodeReport
	if err := c.Get(ctx, types.NamespacedName{Name: patrolRep.Name}, &gotPatrol); err != nil {
		t.Fatal(err)
	}
	ns, jobName, _ := strings.Cut(gotPatrol.Status.DiagnosticJob, "/")
	var job batchv1.Job
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job); err != nil {
		t.Fatal(err)
	}
	job.Status.Failed = 1
	if err := c.Status().Update(ctx, &job); err != nil {
		t.Fatal(err)
	}
	failedPod := &corev1.Pod{
		Name:      jobName + "-pod",
		Namespace: ns,
		Labels: map[string]string{
			ManagedByLabel:   ManagedByValue,
			testJobNameLabel: jobName,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:  1,
						Reason:    terminatedReasonError,
						StartedAt: metav1.NewTime(now),
					},
				},
			}},
		},
	}
	if err := c.Create(ctx, failedPod); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{Name: patrolRep.Name}); err != nil {
		t.Fatal(err)
	}
	var n3 corev1.Node
	if err := c.Get(ctx, types.NamespacedName{Name: nodes[3].Name}, &n3); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&n3, DefaultUnhealthyTaintKey) {
		t.Fatal("expected Patrol failure to escalate using unhealthy tier despite suspected sub-cap=0")
	}
}

func TestSuspectedBudgetConcurrentReservationsAndUpgrade(t *testing.T) {
	t.Run("concurrent L1 and L2 reservations never exceed total or suspected limits", func(t *testing.T) {
		nodes := make32NodePool()
		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		tracker.SetBudgetParams(10, 1)         // total limit = 4
		tracker.SetSuspectedBudgetParams(5, 0) // suspected limit = 2
		for _, n := range nodes {
			tracker.UpdateNode(n)
		}

		var (
			wg           sync.WaitGroup
			susGranted   atomic.Int32
			unhGranted   atomic.Int32
			startBarrier = make(chan struct{})
		)
		for i := range 16 {
			wg.Add(2)
			go func(idx int) {
				defer wg.Done()
				<-startBarrier
				if ok, _ := tracker.ReserveFor(nodes[idx], QuarantineTierSuspected, 10, 1, 5, 0); ok {
					susGranted.Add(1)
				}
			}(i)
			go func(idx int) {
				defer wg.Done()
				<-startBarrier
				if ok, _ := tracker.ReserveFor(nodes[16+idx], QuarantineTierUnhealthy, 10, 1, 5, 0); ok {
					unhGranted.Add(1)
				}
			}(i)
		}
		close(startBarrier)
		wg.Wait()

		sus := susGranted.Load()
		unh := unhGranted.Load()
		if sus > 2 {
			t.Fatalf("concurrent suspected reservations = %d, exceeds suspected limit 2", sus)
		}
		if sus+unh != 4 {
			t.Fatalf("total concurrent reservations = %d (sus=%d, unh=%d), want exact total limit 4", sus+unh, sus, unh)
		}
	})

	t.Run("same-node reservation upgrades from suspected to unhealthy without downgrading", func(t *testing.T) {
		nodes := make32NodePool()
		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		tracker.SetBudgetParams(10, 1)         // total limit = 4
		tracker.SetSuspectedBudgetParams(0, 1) // suspected limit = 1
		for _, n := range nodes {
			tracker.UpdateNode(n)
		}

		// L2 reserves node 0 (takes the single suspected slot).
		if ok, reason := tracker.ReserveFor(nodes[0], QuarantineTierSuspected, 10, 1, 0, 1); !ok {
			t.Fatalf("expected node 0 suspected reservation allowed, got %q", reason)
		}
		// Node 1 suspected is blocked (suspected slot 1/1 busy).
		if ok, _ := tracker.ReserveFor(nodes[1], QuarantineTierSuspected, 10, 1, 0, 1); ok {
			t.Fatal("expected node 1 suspected reservation blocked while node 0 holds suspected reservation")
		}
		// L1 arrives for node 0 -> upgrades node 0's reservation to Unhealthy and frees the suspected slot!
		if ok, reason := tracker.ReserveFor(nodes[0], QuarantineTierUnhealthy, 10, 1, 0, 1); !ok {
			t.Fatalf("expected node 0 upgrade to unhealthy allowed, got %q", reason)
		}
		// Re-calling Suspected on node 0 must NOT downgrade its unhealthy reservation.
		if ok, reason := tracker.ReserveFor(nodes[0], QuarantineTierSuspected, 10, 1, 0, 1); !ok {
			t.Fatalf("expected repeat reservation on node 0 allowed, got %q", reason)
		}
		// Now node 1 suspected MUST succeed because node 0's reservation is Unhealthy, not Suspected!
		if ok, reason := tracker.ReserveFor(nodes[1], QuarantineTierSuspected, 10, 1, 0, 1); !ok {
			t.Fatalf("expected node 1 suspected reservation allowed after node 0 upgraded, got %q", reason)
		}
	})
}

func TestPolicySuspectedBudgetCompileHotUpdateAndStatus(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 17, 0, 0, 0, time.UTC)

	objs := make([]client.Object, 0, 22)
	for i := range 20 {
		n := makeNode(fmt.Sprintf("h100-%02d", i))
		n.Labels = map[string]string{testPoolKey: testPoolH100}
		if i == 0 {
			EnsureTaint(n, DefaultUnhealthyTaintKey, TaintValueTrue)
		}
		if i == 1 {
			EnsureTaint(n, DefaultSuspectedTaintKey, TaintValueTrue)
		}
		objs = append(objs, n)
	}

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       testPoolH100Name,
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(20)), // 20% of 20 = 4
				MinAllowed:          new(int32(1)),
				MaxSuspectedPercent: new(int32(10)), // 10% of 20 = 2
				MaxSuspectedMin:     new(int32(0)),
			},
		},
	}
	invalidPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "invalid-suspected-min",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Budget: &nhv1alpha1.BudgetSpec{
				MaxSuspectedMin: new(int32(2)), // invalid without maxSuspectedPercent (CLI default unset)
			},
		},
	}
	objs = append(objs, pol, invalidPol)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&nhv1alpha1.NodeHealthPolicy{}).
		Build()

	store := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}, nil)
	rec := &NodeHealthPolicyReconciler{
		Client:   c,
		Policies: store,
		Now:      func() time.Time { return now },
	}
	ctx := context.Background()

	// 1. Reconcile valid policy -> verify status breakdown & PoolSnapshots.
	if _, err := rec.Reconcile(ctx, ctrl.Request{Name: pol.Name}); err != nil {
		t.Fatalf("reconcile valid policy: %v", err)
	}
	var got nhv1alpha1.NodeHealthPolicy
	if err := c.Get(ctx, types.NamespacedName{Name: pol.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.PoolNodes != 20 || got.Status.QuarantinedNodes != 2 ||
		got.Status.UnhealthyNodes != 1 || got.Status.SuspectedNodes != 1 ||
		got.Status.BudgetLimit != 4 || got.Status.SuspectedBudgetLimit != 2 {
		t.Fatalf("unexpected policy status: %+v", got.Status)
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, conditionTypeReady)
	if readyCond == nil || readyCond.Status != metav1.ConditionTrue ||
		!strings.Contains(readyCond.Message, "suspected limit 2") {
		t.Fatalf("unexpected Ready condition: %+v", readyCond)
	}
	snaps := store.PoolSnapshots()
	if len(snaps) != 1 || snaps[0].BudgetLimit != 4 || snaps[0].SuspectedBudgetLimit != 2 {
		t.Fatalf("unexpected PoolSnapshots: %+v", snaps)
	}

	// 2. Hot-update budget.maxSuspectedPercent to 0 + maxSuspectedMin=1 (fixed cap 1) -> status refreshes immediately!
	got.Generation = 2
	got.Spec.Budget.MaxSuspectedPercent = new(int32(0))
	got.Spec.Budget.MaxSuspectedMin = new(int32(1))
	if err := c.Update(ctx, &got); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Reconcile(ctx, ctrl.Request{Name: pol.Name}); err != nil {
		t.Fatalf("reconcile updated policy: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: pol.Name}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.SuspectedBudgetLimit != 1 {
		t.Fatalf("expected SuspectedBudgetLimit=1 after hot update, got %d", got.Status.SuspectedBudgetLimit)
	}

	// 3. Invalid policy (maxSuspectedMin without maxSuspectedPercent) -> Ready=False (InvalidSpec).
	if _, err := rec.Reconcile(ctx, ctrl.Request{Name: invalidPol.Name}); err != nil {
		t.Fatalf("reconcile invalid policy: %v", err)
	}
	if store.InvalidPolicyCount() != 1 {
		t.Fatalf("expected InvalidPolicyCount=1, got %d", store.InvalidPolicyCount())
	}
	var gotInvalid nhv1alpha1.NodeHealthPolicy
	if err := c.Get(ctx, types.NamespacedName{Name: invalidPol.Name}, &gotInvalid); err != nil {
		t.Fatal(err)
	}
	invCond := meta.FindStatusCondition(gotInvalid.Status.Conditions, conditionTypeReady)
	if invCond == nil || invCond.Status != metav1.ConditionFalse || invCond.Reason != "InvalidSpec" {
		t.Fatalf("expected InvalidSpec condition, got %+v", invCond)
	}
}

func TestPolicySuspectedBudgetGlobalInheritanceAndOptOut(t *testing.T) {
	globalStore := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 20,
			MinAllowed:          1,
			MaxSuspectedPercent: new(5),
			MaxSuspectedMin:     1,
		},
	}, nil)
	inheritPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "inherit-global-suspected",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Budget: &nhv1alpha1.BudgetSpec{
				MaxSuspectedMin: new(int32(2)), // inherits global maxSuspectedPercent=5
			},
		},
	}
	if err := globalStore.UpsertPolicy(inheritPol); err != nil {
		t.Fatalf("expected policy inheriting global maxSuspectedPercent to compile, got: %v", err)
	}
	optOutPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "opt-out-suspected",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolA100}},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(20)),
				MaxSuspectedPercent: new(int32(100)), // explicitly share full pool budget
			},
		},
	}
	if err := globalStore.UpsertPolicy(optOutPol); err != nil {
		t.Fatalf("expected 100pct opt-out policy to compile, got: %v", err)
	}
	for i := range 20 {
		n := makeNode(fmt.Sprintf("a100-%02d", i))
		n.Labels = map[string]string{testPoolKey: testPoolA100}
		globalStore.UpdateNode(n)
	}
	stats := globalStore.PolicyPoolDetailedStats(optOutPol.Name)
	if stats.BudgetLimit != 4 || stats.SuspectedBudgetLimit != 4 {
		t.Fatalf("expected 100pct opt-out policy to share full budget (4/4), got %+v", stats)
	}
}
