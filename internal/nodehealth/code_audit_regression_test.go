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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	auditRepA       = "rep-a"
	auditRepB       = "rep-b"
	auditPeerTarget = "gpu-target-1"
	auditLogsNode   = "gpu-logs-1"
	auditLogsReport = "rep-logs"
	auditRackKey    = "rack"
	auditRack1      = "rack-1"
	auditRemNode    = "rem-node-1"
)

func TestAuditC1_PolicyStoreImmediateReindexAndBudgetEnforcement(t *testing.T) {
	nodeStore := toolscache.NewStore(toolscache.MetaNamespaceKeyFunc)
	nodes := make([]*corev1.Node, 20)
	for i := range 20 {
		n := makeNode(fmt.Sprintf("gpu-%02d", i))
		n.Labels = map[string]string{testPoolKey: testPoolA100, auditRackKey: auditRack1}
		if i == 0 {
			EnsureTaint(n, DefaultUnhealthyTaintKey, TaintValueTrue)
		}
		nodes[i] = n
		if err := nodeStore.Add(n); err != nil {
			t.Fatal(err)
		}
	}

	store := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}, nil)
	store.SetNodeStore(nodeStore)
	for _, n := range nodes {
		store.UpdateNode(n)
	}

	// Creating a new policy must immediately reindex from the attached Node store
	// so the newly allocated PoolTracker is never exposed empty (preventing QuarantineBudget bypass).
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "a100-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolA100}},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(5)),
				MinAllowed:          new(int32(1)),
			},
		},
	}
	if _, err := store.UpsertPolicyChanged(pol); err != nil {
		t.Fatal(err)
	}
	if store.NeedsReindex() {
		t.Fatal("expected NeedsReindex() == false immediately after UpsertPolicyChanged with attached nodeStore")
	}
	eff, matched := store.ResolveForNode(nodes[1])
	if !matched || eff.PolicyName != "a100-pool" {
		t.Fatalf("expected nodes[1] resolved to a100-pool, got matched=%v policy=%q", matched, eff.PolicyName)
	}
	ok, _, _, err := eff.Budget.canQuarantineWithScope(nodes[1], QuarantineTierUnhealthy)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("expected QuarantineBudget to block nodes[1] (1/20 already quarantined = 5% limit)")
	}

	// Deleting the policy must publish snapshot before version bump and immediately reindex back to defaultTracker.
	store.DeletePolicy("a100-pool")
	if store.NeedsReindex() {
		t.Fatal("expected NeedsReindex() == false immediately after DeletePolicy with attached nodeStore")
	}
	effAfter, matchedAfter := store.ResolveForNode(nodes[1])
	if !matchedAfter || effAfter.PolicyName != "" {
		t.Fatalf("expected fallback to default pool after delete, got matched=%v policy=%q", matchedAfter, effAfter.PolicyName)
	}
	okAfter, _, _, err := effAfter.Budget.canQuarantineWithScope(nodes[1], QuarantineTierUnhealthy)
	if err != nil {
		t.Fatal(err)
	}
	if okAfter {
		t.Fatal("expected default pool QuarantineBudget to still account for quarantined nodes[0] after policy delete")
	}
}

func TestAuditC2_AutoClearHealthyProtectsL2L3AndAutoVerifyNodes(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	rules := mustRules(t, testXidCond+"=True")

	l3Node := makeTaintedNode("l3-bad-01", DefaultUnhealthyTaintKey)
	l3Node.Annotations = map[string]string{
		QuarantineSourceAnnotation: "L3/nodereport/rep-1",
		QuarantineReasonAnnotation: testNCCLReason,
	}
	rmaNode := makeTaintedNode("rma-node-01", DefaultUnhealthyTaintKey)
	rmaNode.Annotations = map[string]string{
		QuarantineSourceAnnotation: "L1/condition",
		RepairRequiredAnnotation:   annotationValueTrue,
	}
	onboardNode := makeTaintedNode("onboard-01", DefaultUnhealthyTaintKey)
	onboardNode.Annotations = map[string]string{
		AutoVerifyAnnotation: annotationValueTrue,
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(l3Node, rmaNode, onboardNode).
		Build()
	store := newTestPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		AutoClearHealthy:    true,
	}, l3Node, rmaNode, onboardNode)
	r := &NodeConditionReconciler{
		Client:           c,
		Policies:         store,
		EnableAutoVerify: true,
		Now:              func() time.Time { return now },
	}

	// L3 and RMA nodes must retain their unhealthy taint even with AutoClearHealthy=true.
	for _, name := range []string{"l3-bad-01", "rma-node-01"} {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: name}); err != nil {
			t.Fatal(err)
		}
		var got corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &got); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&got, DefaultUnhealthyTaintKey) {
			t.Fatalf("AutoClearHealthy stripped permanent taint from protected node %s", name)
		}
	}

	// Onboarding node: Reconcile #1 creates Verify report & clears auto-verify annotation;
	// Reconcile #2 must STILL preserve unhealthy taint until Verify passes.
	for round := 1; round <= 2; round++ {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: "onboard-01"}); err != nil {
			t.Fatalf("round %d reconcile: %v", round, err)
		}
		var got corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: "onboard-01"}, &got); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&got, DefaultUnhealthyTaintKey) {
			t.Fatalf("round %d: AutoClearHealthy stripped unhealthy taint from onboarding node before Verify", round)
		}
	}
}

func TestAuditC3_DomainCorrelationNoInfiniteSelfExtensionAndHardCap(t *testing.T) {
	tracker := NewDomainCorrelationTracker()
	cfg := DomainCorrelationConfig{
		TopologyLabels:   []string{auditRackKey},
		Window:           2 * time.Minute,
		MinAffectedNodes: 3,
		Cooldown:         5 * time.Minute,
	}
	base := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	n1 := makeNode("r1-n1")
	n2 := makeNode("r1-n2")
	n3 := makeNode("r1-n3")
	n1.Labels = map[string]string{auditRackKey: auditRack1}
	n2.Labels = map[string]string{auditRackKey: auditRack1}
	n3.Labels = map[string]string{auditRackKey: auditRack1}

	// Trip domain correlation with 3 nodes at T=0..20s -> trippedUntil = T+5m20s.
	_ = tracker.CheckAndRecord("p1", cfg, n1, "RDMALinkDown", nil, base)
	_ = tracker.CheckAndRecord("p1", cfg, n2, "RDMALinkDown", nil, base.Add(10*time.Second))
	dec3 := tracker.CheckAndRecord("p1", cfg, n3, "RDMALinkDown", nil, base.Add(20*time.Second))
	if !dec3.Suppressed || !dec3.NewlyTripped {
		t.Fatalf("expected 3rd node to trip domain correlation, got %+v", dec3)
	}

	// After window=2m elapses (n2 and n3 age out), lone n1 keeps retrying every minute:
	// trippedUntil MUST stay fixed at T+5m20s instead of self-extending to T+8m/9m/10m.
	for min := 3; min <= 5; min++ {
		dec := tracker.CheckAndRecord("p1", cfg, n1, "RDMALinkDown", nil, base.Add(time.Duration(min)*time.Minute))
		if !dec.Suppressed {
			t.Fatalf("minute %d: expected suppression during original cooldown", min)
		}
		if dec.NewlyTripped {
			t.Fatalf("minute %d: single remaining node must not re-trip NewlyTripped", min)
		}
	}
	// At T+5m21s (> T+5m20s), cooldown must have expired naturally for lone n1.
	decAfter := tracker.CheckAndRecord("p1", cfg, n1, "RDMALinkDown", nil, base.Add(5*time.Minute+21*time.Second))
	if decAfter.Suppressed {
		t.Fatalf("expected suppression to expire after cooldown when only 1 node remains, got %+v", decAfter)
	}

	// Verify hard cap at maxDomainCorrelationBuckets even under unique faultKeys within window.
	for i := range maxDomainCorrelationBuckets + 128 {
		_ = tracker.CheckAndRecord("p1", cfg, n1, fmt.Sprintf("RandFault-%d", i), nil, base.Add(7*time.Minute))
	}
	if len(tracker.buckets) > maxDomainCorrelationBuckets {
		t.Fatalf("domain correlation buckets exceeded hard cap: got %d > %d", len(tracker.buckets), maxDomainCorrelationBuckets)
	}
}

func TestAuditH2H3_EventBridgeNamespaceBindingAndRecentCompaction(t *testing.T) {
	ev := &eventsv1.Event{
		Name:      "ev-1",
		Namespace: "evil-ns",
		Regarding: corev1.ObjectReference{Kind: jobKind, Namespace: "", Name: "victim-ns/train-job"},
	}
	taskRef := extractEventTaskRef(ev)
	if !strings.HasPrefix(taskRef, "evil-ns/") {
		t.Fatalf("expected TaskRef bound to Event namespace evil-ns/, got %q", taskRef)
	}

	// Verify countActiveReportsWithRecent does not truncate remaining entries after hitting a duplicate.
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	shard := &nodeBridgeShard{}
	recordRecentBridgeCreate(shard, "gpu-1", "rep-1", "ns/t1", now)
	recordRecentBridgeCreate(shard, "gpu-1", "rep-2", "ns/t2", now)
	recordRecentBridgeCreate(shard, "gpu-1", "rep-3", "ns/t3", now)
	_, reason := countActiveReportsWithRecent(shard, "gpu-1", nil, &nhv1alpha1.NodeReport{
		Name: "rep-1-dup",
		Spec: nhv1alpha1.NodeReportSpec{TaskRef: "ns/t1"},
	}, now)
	if reason != "active_task_report" {
		t.Fatalf("expected active_task_report dedup, got %q", reason)
	}
	if gotLen := len(shard.recent["gpu-1"]); gotLen != 3 {
		t.Fatalf("expected all 3 recent entries preserved after early dedup hit, got %d", gotLen)
	}
}

func TestAuditH4_PoolTrackerRefCountAndSuspectedSubCap(t *testing.T) {
	nodes := make([]*corev1.Node, 20)
	tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	tracker.SetBudgetParams(5, 1)          // total limit = 1
	tracker.SetSuspectedBudgetParams(0, 0) // suspected limit = 0
	for i := range 20 {
		nodes[i] = makeNode(fmt.Sprintf("n-%02d", i))
		tracker.UpdateNode(nodes[i])
	}

	// Concurrent callers both reserve nodes[0] under Unhealthy tier; releasing one must keep the reservation alive.
	if ok, _ := tracker.ReserveFor(nodes[0], QuarantineTierUnhealthy, 5, 1, 0, 0); !ok {
		t.Fatal("expected first reservation on nodes[0] allowed")
	}
	if ok, _ := tracker.ReserveFor(nodes[0], QuarantineTierUnhealthy, 5, 1, 0, 0); !ok {
		t.Fatal("expected second concurrent reservation on nodes[0] allowed")
	}
	// Suspected caller trying to piggyback on nodes[0] when suspectedLimit==0 must be blocked.
	if ok, _ := tracker.ReserveFor(nodes[0], QuarantineTierSuspected, 5, 1, 0, 0); ok {
		t.Fatal("expected suspected caller blocked when suspectedLimit==0 even if node holds unhealthy reservation")
	}
	tracker.ReleaseReservation(nodes[0].Name)
	if ok, _ := tracker.ReserveFor(nodes[1], QuarantineTierUnhealthy, 5, 1, 0, 0); ok {
		t.Fatal("expected nodes[1] still blocked while second concurrent caller holds nodes[0] reservation")
	}
	tracker.ReleaseReservation(nodes[0].Name)
	if ok, _ := tracker.ReserveFor(nodes[1], QuarantineTierUnhealthy, 5, 1, 0, 0); !ok {
		t.Fatal("expected nodes[1] allowed after all refs on nodes[0] released")
	}
}

type fakePeerLeasePool struct {
	mu      sync.Mutex
	standby []string
	leases  map[string]string
	acqs    int
}

func (p *fakePeerLeasePool) TryAcquireGoldenPeer(_ *corev1.Node, reportName string, _ time.Duration, _ time.Time) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.leases == nil {
		p.leases = make(map[string]string)
	}
	for _, n := range p.standby {
		if holder, busy := p.leases[n]; !busy || holder == reportName {
			p.leases[n] = reportName
			p.acqs++
			return n, true
		}
	}
	return "", false
}

func (p *fakePeerLeasePool) ReleaseGoldenPeer(peerNodeName, reportName string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.leases[peerNodeName] == reportName {
		delete(p.leases, peerNodeName)
	}
}

func TestAuditH5_GoldenPeerSiblingSharingAndWatchRouting(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	target := makeNode(auditPeerTarget)
	repA := &nhv1alpha1.NodeReport{
		Name:              auditRepA,
		UID:               "uid-a",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: auditPeerTarget,
			Severity: nhv1alpha1.SeveritySuspected,
			Reason:   "RDMATimeout",
			TaskRef:  "ml/job-1",
		},
	}
	repB := &nhv1alpha1.NodeReport{
		Name:              auditRepB,
		UID:               "uid-b",
		CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: auditPeerTarget,
			Severity: nhv1alpha1.SeveritySuspected,
			Reason:   "RDMATimeout",
			TaskRef:  "ml/job-2",
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(target, repA, repB).
		Build()

	peerPool := &fakePeerLeasePool{standby: []string{"standby-peer-1"}}
	prof := DiagnosticProfileConfig{
		Name:             "rdma-check",
		Image:            testDiagImage,
		PeerMode:         DiagnosticPeerModeGoldenPeer,
		PeerFallbackMode: PeerFallbackModeInconclusive,
	}
	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: defaultDiagNamespace,
		GoldenPeerPool:      peerPool,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			MinDistinctTasks: 2,
			DefaultProfile:   prof,
		}, target),
		Now: func() time.Time { return now },
	}

	// Reconcile repA -> leases standby-peer-1 and launches diag-peer-rep-a.
	resA, err := r.Reconcile(context.Background(), ctrl.Request{Name: auditRepA})
	if err != nil || resA.RequeueAfter <= 0 {
		t.Fatalf("rep-a expected waitingPeer requeue, got res=%+v err=%v", resA, err)
	}
	// Concurrent sibling repB reconciles while peer responder is still starting:
	// MUST wait on repA's responder Job instead of failing Inconclusive(NoGoldenPeerAvailable).
	resB, err := r.Reconcile(context.Background(), ctrl.Request{Name: auditRepB})
	if err != nil || resB.RequeueAfter <= 0 {
		t.Fatalf("rep-b expected to share waitingPeer requeue, got res=%+v err=%v", resB, err)
	}
	var gotB nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: auditRepB}, &gotB); err != nil {
		t.Fatal(err)
	}
	if gotB.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		t.Fatalf("rep-b phase = %s, want Diagnosing (must not fail Inconclusive)", gotB.Status.Phase)
	}
	if peerPool.acqs != 1 {
		t.Fatalf("expected exactly 1 peer acquisition shared across siblings, got %d", peerPool.acqs)
	}

	// Verify GoldenPeer responder Job carries GoldenPeerTargetNodeAnnotation and maps back to target NodeReport.
	var peerJob batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: defaultDiagNamespace, Name: GoldenPeerJobName(auditRepA),
	}, &peerJob); err != nil {
		t.Fatal(err)
	}
	if peerJob.Annotations[GoldenPeerTargetNodeAnnotation] != auditPeerTarget {
		t.Fatalf("missing GoldenPeerTargetNodeAnnotation on responder Job: %+v", peerJob.Annotations)
	}
	reqs := r.mapDiagnosticJobToReports(context.Background(), &peerJob)
	if len(reqs) == 0 || reqs[0].Name != auditRepA {
		t.Fatalf("expected responder Job watch to route back to rep-a, got %+v", reqs)
	}
}

func TestAuditH6H7H8M1_DiagnosticCompatibilityOOMPreemptAndLogsUnavailable(t *testing.T) {
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

	// H8: Running pod preempted/evicted (non-zero StartedAt) must NOT count as hardware execution failure.
	startedAt := metav1.NewTime(now.Add(-2 * time.Minute))
	preemptedPod := corev1.Pod{
		Status: corev1.PodStatus{
			Phase:  corev1.PodFailed,
			Reason: "Preempted",
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:  137,
						StartedAt: startedAt,
					},
				},
			}},
		},
	}
	if hasDiagnosticExecutionEvidence(&nhv1alpha1.NodeReport{
		Status: nhv1alpha1.NodeReportStatus{DiagnosticStartedAt: &startedAt},
	}, []corev1.Pod{preemptedPod}) {
		t.Fatal("preempted diagnostic pod must not count as hardware execution evidence")
	}

	// H8: DisruptionTarget=True condition must also be classified as NotExecuted.
	disruptedPod := corev1.Pod{
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			Conditions: []corev1.PodCondition{{
				Type:    corev1.DisruptionTarget,
				Status:  corev1.ConditionTrue,
				Reason:  "PreemptionByScheduler",
				Message: "Preempted by higher-priority training pod",
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:  143,
						StartedAt: startedAt,
					},
				},
			}},
		},
	}
	notExec, res := classifyFailedDiagnosticJob(&nhv1alpha1.NodeReport{
		Status: nhv1alpha1.NodeReportStatus{DiagnosticStartedAt: &startedAt},
	}, &batchv1.Job{}, []corev1.Pod{disruptedPod}, now)
	if !notExec || res.ConditionReason != ReasonDiagnosticNotExecuted {
		t.Fatalf("expected DisruptionTarget pod -> NotExecuted, got notExec=%v res=%+v", notExec, res)
	}

	// M1: Container cgroup OOMKilled must be classified as Inconclusive(DiagnosticOOMKilled).
	oomPod := corev1.Pod{
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:  137,
						Reason:    terminatedReasonOOMKilled,
						StartedAt: startedAt,
					},
				},
			}},
		},
	}
	notExecOOM, resOOM := classifyFailedDiagnosticJob(&nhv1alpha1.NodeReport{
		Status: nhv1alpha1.NodeReportStatus{DiagnosticStartedAt: &startedAt},
	}, &batchv1.Job{}, []corev1.Pod{oomPod}, now)
	if !notExecOOM || resOOM.ConditionReason != ReasonDiagnosticOOMKilled || resOOM.MetricReason != metricReasonOOMKilled {
		t.Fatalf("expected OOMKilled -> DiagnosticOOMKilled, got notExec=%v res=%+v", notExecOOM, resOOM)
	}

	// M1: Succeeded diagnostic Job whose Pod logs return 404 NotFound -> Inconclusive(DiagnosticLogsUnavailable).
	s := testScheme(t)
	n1 := makeTaintedNode(auditLogsNode, DefaultSuspectedTaintKey)
	job := &batchv1.Job{
		Name:      "diag-rep-logs",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: auditLogsNode},
		Annotations: map[string]string{
			NodeNameAnnotation:          auditLogsNode,
			ReportActionAnnotation:      string(nhv1alpha1.ActionReport),
			DiagnosticProfileAnnotation: "gpu-verify",
		},
		Status: batchv1.JobStatus{
			Succeeded:  1,
			Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
		},
	}
	pod := &corev1.Pod{
		Name:      "diag-rep-logs-pod",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{ManagedByLabel: ManagedByValue, podJobNameLabel: job.Name},
		Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	rep := &nhv1alpha1.NodeReport{
		Name:       auditLogsReport,
		Finalizers: []string{ReportFinalizer},
		Spec:       nhv1alpha1.NodeReportSpec{NodeName: auditLogsNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: testSlowReason},
		Status: nhv1alpha1.NodeReportStatus{
			Phase:         nhv1alpha1.ReportPhaseDiagnosing,
			DiagnosticJob: defaultDiagNamespace + "/" + job.Name,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, job, pod, rep).Build()
	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		DiagnosticNamespace: defaultDiagNamespace,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Name:           "gpu-verify",
				Image:          testDiagImage,
				MinMetricValue: 200,
			},
		}, n1),
		LogReader: func(context.Context, string, string, string) (string, error) {
			return "", apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, pod.Name)
		},
		Now: func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: auditLogsReport}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: auditLogsReport}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseInconclusive {
		t.Fatalf("expected Inconclusive on GC'd logs, got phase=%s msg=%s", gotRep.Status.Phase, gotRep.Status.Message)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: auditLogsNode}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatal("succeeded diagnostic with unavailable logs must not permanently quarantine healthy node")
	}

	// H6: Active Patrol Job must not be attached by Fault report.
	patrolJob := &batchv1.Job{
		Annotations: map[string]string{
			ReportActionAnnotation:      string(nhv1alpha1.ActionPatrol),
			DiagnosticProfileAnnotation: "idle-patrol",
		},
	}
	faultRep := &nhv1alpha1.NodeReport{Spec: nhv1alpha1.NodeReportSpec{Action: nhv1alpha1.ActionReport}}
	if isCompatibleDiagnosticJob(patrolJob, faultRep, DiagnosticProfileConfig{Name: "rdma-check"}) {
		t.Fatal("fault report must not attach to active Patrol Job")
	}
	if isCompatibleDiagnosticJob(&batchv1.Job{
		Annotations: map[string]string{
			ReportActionAnnotation:      string(nhv1alpha1.ActionReport),
			DiagnosticProfileAnnotation: "nccl-check",
		},
	}, faultRep, DiagnosticProfileConfig{Name: "storage-check"}) {
		t.Fatal("fault report with different profile must not attach to mismatched profile Job")
	}
}

func TestAuditH10M3L2_SecurityImagePrefixPolicyCompileAndMetricDedup(t *testing.T) {
	// H10: MatchesAllowedImagePrefix blocks :tag@sha256: override and unqualified :port/ hijack.
	if MatchesAllowedImagePrefix("ghcr.io/scclabs/diag:v1.0@sha256:deadbeef", []string{"ghcr.io/scclabs/diag:v1.0"}) {
		t.Fatal("tag-pinned prefix must reject appended @sha256 digest")
	}
	if MatchesAllowedImagePrefix("scclabs:5000/attacker/evil:latest", []string{"scclabs"}) {
		t.Fatal("unqualified prefix must reject :port/ registry hijack")
	}
	if !MatchesAllowedImagePrefix("ghcr.io/scclabs/diag:v1.0", []string{"ghcr.io/scclabs/diag:v1.0"}) {
		t.Fatal("exact tag-pinned match must still be allowed")
	}
	if !MatchesAllowedImagePrefix("cr.dev1.bz1.paratera.com:7443/tests/diag@sha256:abc", []string{"cr.dev1.bz1.paratera.com:7443/tests/"}) {
		t.Fatal("registry with port + trailing slash must remain allowed")
	}

	// H10/H11: Policy compile security rejections.
	store := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}, nil)
	badPolicies := []struct {
		name string
		pol  *nhv1alpha1.NodeHealthPolicy
	}{
		{
			name: "critical priorityClassName rejected",
			pol: &nhv1alpha1.NodeHealthPolicy{
				Name: "bad-pc", Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{
						DefaultProfile: "p",
						Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: "p", Image: testDiagImage, PriorityClassName: "system-node-critical"}},
					},
				},
			},
		},
		{
			name: "non-extended acceleratorResource cpu rejected",
			pol: &nhv1alpha1.NodeHealthPolicy{
				Name: "bad-accel", Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{
						DefaultProfile: "p",
						Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: "p", Image: testDiagImage, AcceleratorResource: testPoolCPU, GPUCount: 100}},
					},
				},
			},
		},
		{
			name: "non-extended expectedAllocatable rejected",
			pol: &nhv1alpha1.NodeHealthPolicy{
				Name: "bad-alloc", Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					ExpectedAllocatable: &nhv1alpha1.ExpectedAllocatableSpec{
						Resources: map[string]string{testPoolCPU: "64"},
					},
				},
			},
		},
		{
			name: "unbounded extraResource ephemeral-storage rejected",
			pol: &nhv1alpha1.NodeHealthPolicy{
				Name: "bad-extra", Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{
						DefaultProfile: "p",
						Profiles: []nhv1alpha1.DiagnosticProfile{{
							Name: "p", Image: testDiagImage,
							ExtraResources: map[string]string{"ephemeral-storage": "100Ti"},
						}},
					},
				},
			},
		},
	}
	for _, tc := range badPolicies {
		if err := store.UpsertPolicy(tc.pol); err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	// M3: ParseAllDiagnosticMetrics deduplicates by name before capping to 64.
	var sb strings.Builder
	sb.WriteString(`{"metric":{"name":"dcgm_diag_pass","value":1,"unit":"bool"}}` + "\n")
	for i := range 80 {
		fmt.Fprintf(&sb, `{"metric":{"name":"iter_bw","value":%d,"unit":"GB/s"}}`+"\n", 300+i)
	}
	parsed := ParseAllDiagnosticMetrics(sb.String())
	foundDCGM := false
	for _, m := range parsed {
		if m.Name == testBenchMetricDCGM {
			foundDCGM = true
		}
	}
	if !foundDCGM {
		t.Fatalf("expected early required metric dcgm_diag_pass preserved after 80 repeated iter_bw lines, got %+v", parsed)
	}

	// L2: reportGCJitter spans full [0, 5m) range rather than truncating at 4.29s.
	maxSeen := time.Duration(0)
	for i := range 50 {
		j := reportGCJitter(fmt.Sprintf("rep-storm-%d", i), 72*time.Hour)
		if j > maxSeen {
			maxSeen = j
		}
	}
	if maxSeen <= 10*time.Second {
		t.Fatalf("expected reportGCJitter > 10s across 50 names for 72h TTL, maxSeen=%s", maxSeen)
	}
}

func TestAuditH13H14M6M7_FailoverStaticPodDrainGraceAndRemediationAPIReader(t *testing.T) {
	now := time.Date(2026, 12, 23, 11, 0, 0, 0, time.UTC)

	// H14: Static/mirror pod must NOT mark standby node busy in NodeVictimTracker.
	vt := NewNodeVictimTracker(nil, nil, 10*time.Minute)
	mirrorPod := &corev1.Pod{
		Name:        "nginx-proxy-standby-1",
		Namespace:   "kube-system",
		UID:         "uid-mirror-1",
		Annotations: map[string]string{mirrorPodAnnotation: "abc123"},
		OwnerReferences: []metav1.OwnerReference{{
			Kind:       kindNode,
			Name:       "standby-1",
			UID:        "node-uid-1",
			Controller: new(true),
		}},
		Spec:   corev1.PodSpec{NodeName: "standby-1"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	vt.ObservePod(mirrorPod)
	if vt.HasActiveWorkloadPods("standby-1") {
		t.Fatal("static/mirror pod must not mark standby node busy")
	}
	if id := DeriveFailoverID(mirrorPod, nil); id != "" {
		t.Fatalf("static/mirror pod must not derive failover ID, got %q", id)
	}

	// M6: DeriveFailoverIDFromTaskRefWithKind returns "" for non-label kind.
	if got := DeriveFailoverIDFromTaskRefWithKind("ml/pod-1", "UnknownKind", nil); got != "" {
		t.Fatalf("expected empty failover ID for UnknownKind, got %q", got)
	}
	// M6: matchesRequiredLabels does not treat missing badNode label as wildcard.
	unlabeledBad := makeNode("amd-bad")
	h100Spare := makeNode("h100-spare")
	h100Spare.Labels = map[string]string{"gpu.scclabs.dev/model": "NVIDIA-H100"}
	if matchesRequiredLabels(unlabeledBad, h100Spare, []string{"gpu.scclabs.dev/model"}) {
		t.Fatal("unlabeled badNode must not match labeled H100 standby")
	}

	// M7: Policy DrainPreGracePeriod=0s overrides non-zero global PreDrainGracePeriod.
	drainRec := &NodeDrainReconciler{PreDrainGracePeriod: 5 * time.Minute}
	if got := drainRec.effectivePreDrainGrace(ResolvedPolicy{
		PolicyName:          "fast-drain",
		DrainPreGracePeriod: 0,
		DrainPreGraceSet:    true,
	}); got != 0 {
		t.Fatalf("expected policy 0s preDrainGracePeriod to override global 5m, got %s", got)
	}

	// H13: NodeRemediationReconciler.reconcileVerifying consults APIReader before declaring verify_report_deleted.
	s := testScheme(t)
	node := makeTaintedNode(auditRemNode, DefaultUnhealthyTaintKey)
	node.Annotations = map[string]string{
		RemediationStateAnnotation:        RemediationStateVerifying,
		RemediationStepAnnotation:         "0",
		RemediationActionAnnotation:       string(nhv1alpha1.RemediationActionGPUReset),
		RemediationRequestedAtAnnotation:  now.Add(-time.Minute).Format(time.RFC3339),
		RemediationVerifyReportAnnotation: "verify-lag-report",
	}
	verifyRep := &nhv1alpha1.NodeReport{
		Name:   "verify-lag-report",
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: auditRemNode, Action: nhv1alpha1.ActionVerify, Reason: featVerifyReason},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	}
	// Cached client lacks verifyRep (simulating informer lag); APIReader has it.
	cachedCli := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()
	directCli := fake.NewClientBuilder().WithScheme(s).WithObjects(node, verifyRep).Build()
	remRec := &NodeRemediationReconciler{
		Client:    cachedCli,
		APIReader: directCli,
		Policies: newTestPolicyStore(ResolvedPolicy{
			Remediation: RemediationConfig{
				Enabled: true,
				Steps: []RemediationStepConfig{
					{Action: nhv1alpha1.RemediationActionGPUReset, Timeout: 10 * time.Minute},
					{Action: nhv1alpha1.RemediationActionNodeReboot, Timeout: 10 * time.Minute},
				},
				MaxConcurrent:                 1,
				MaxAttemptsPerWindow:          3,
				Window:                        24 * time.Hour,
				TriggerVerifyAfterRemediation: true,
			},
		}, node),
		Now: func() time.Time { return now },
	}
	res, err := remRec.Reconcile(context.Background(), ctrl.Request{Name: auditRemNode})
	if err != nil || res.RequeueAfter <= 0 {
		t.Fatalf("expected verifying requeue when APIReader finds report, got res=%+v err=%v", res, err)
	}
	var gotNode corev1.Node
	if err := cachedCli.Get(context.Background(), types.NamespacedName{Name: auditRemNode}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if gotNode.Annotations[RemediationStateAnnotation] != RemediationStateVerifying ||
		gotNode.Annotations[RemediationStepAnnotation] != "0" {
		t.Fatalf("cache lag falsely escalated remediation: annotations=%+v", gotNode.Annotations)
	}

	// Exercise listDiagnosticPodsForJobFresh error propagation.
	errReader := &errListReader{err: errors.New("apiserver timeout")}
	diagRec := &NodeReportReconciler{Client: cachedCli, APIReader: errReader}
	if _, err := diagRec.listDiagnosticPodsForJobFresh(context.Background(), defaultDiagNamespace, "j1"); err == nil {
		t.Fatal("expected listDiagnosticPodsForJobFresh to propagate APIReader error instead of swallowing it")
	}
}

type errListReader struct {
	err error
}

func (e *errListReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return e.err
}

func (e *errListReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return e.err
}
