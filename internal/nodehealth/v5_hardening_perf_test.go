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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

const (
	v5TestNodeBad   = "v5-gn-bad"
	v5TestNodeSpare = "v5-gn-spare-1"
	v5TestDiagNS    = "nodehealth-system"
	v5TestDiagImage = "ghcr.io/scclabs/diag:v1"
	v5TestNSMLProd  = "ml-prod"
	v5TestVictimID  = "abcdef0123456789"
	v5TestNodeRes   = "nodes"
	v5TestFioPath   = "/mnt/diag/v5-fio"
)

type v5RecordingNotifier struct {
	mu     sync.Mutex
	events []notify.EventPayload
}

func (n *v5RecordingNotifier) Notify(p notify.EventPayload) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.events = append(n.events, p)
}

func (n *v5RecordingNotifier) count(evName string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, e := range n.events {
		if e.Event == evName {
			c++
		}
	}
	return c
}

func TestB33EventBridgeRejectsCrossNamespaceSpoofingAndDecouplesEvidence(t *testing.T) {
	s := newEventBridgeTestScheme(t)
	now := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)
	gpuNode := &corev1.Node{Name: "v5-ev-gpu-1"}

	// Spoofed event: created in evil-ns but claims regarding.namespace=ml-prod.
	spoofedEv := &eventsv1.Event{
		Namespace:           "evil-ns",
		Name:                "spoofed.1",
		UID:                 types.UID("uid-spoof-1"),
		CreationTimestamp:   metav1.NewTime(now),
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              SuspectedNodeFaultEventReason,
		ReportingController: "training",
		Regarding: corev1.ObjectReference{
			APIVersion: "jobset.x-k8s.io/v1alpha2",
			Kind:       "JobSet",
			Namespace:  v5TestNSMLProd,
			Name:       "fake-jobset",
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       kindNode,
			Name:       gpuNode.Name,
		},
		Note: "node=v5-ev-gpu-1 source=jobset reason=NCCLTimeout: spoofed",
	}

	// Legitimate JobSet event using standard nodehealth.scclabs.dev/evidence-source annotation.
	validEv := &eventsv1.Event{
		Namespace:           v5TestNSMLProd,
		Name:                "valid-js.1",
		UID:                 types.UID("uid-valid-js-1"),
		CreationTimestamp:   metav1.NewTime(now),
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              SuspectedNodeFaultEventReason,
		ReportingController: "jobset-controller",
		Annotations: map[string]string{
			EvidenceSourceAnnotation:               evidenceSourceTenantPod,
			legacyTrainingEvidenceSourceAnnotation: "ignored-lower-priority",
		},
		Regarding: corev1.ObjectReference{
			APIVersion: "jobset.x-k8s.io/v1alpha2",
			Kind:       "JobSet",
			Namespace:  v5TestNSMLProd,
			Name:       "llm-train",
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       kindNode,
			Name:       gpuNode.Name,
		},
		Note: "node=v5-ev-gpu-1 source=jobset reason=NCCLTimeout: timeout",
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(gpuNode, spoofedEv, validEv).Build()
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		MinDistinctTasks: 2,
	})
	rec := &EventBridgeReconciler{
		Client:            c,
		Policies:          store,
		AllowedNamespaces: []string{v5TestNSMLProd},
		EnableFailover:    true,
		Now:               func() time.Time { return now },
	}

	beforeMismatch := readPromCounter(t, metrics.EventBridgeEventsTotal.WithLabelValues(bridgeResultSkipped, "namespace_mismatch"))
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{
		Namespace: spoofedEv.Namespace, Name: spoofedEv.Name,
	}); err != nil {
		t.Fatalf("reconcile spoofed event: %v", err)
	}
	afterMismatch := readPromCounter(t, metrics.EventBridgeEventsTotal.WithLabelValues(bridgeResultSkipped, "namespace_mismatch"))
	if afterMismatch-beforeMismatch != 1 {
		t.Fatalf("expected namespace_mismatch skip counter +1, got delta=%v", afterMismatch-beforeMismatch)
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{
		Namespace: validEv.Namespace, Name: validEv.Name,
	}); err != nil {
		t.Fatalf("reconcile valid JobSet event: %v", err)
	}

	var reps nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &reps); err != nil {
		t.Fatal(err)
	}
	if len(reps.Items) != 1 {
		t.Fatalf("expected exactly 1 NodeReport (spoofed blocked), got %d", len(reps.Items))
	}
	rep := reps.Items[0]
	if rep.Annotations[EvidenceSourceAnnotation] != evidenceSourceTenantPod {
		t.Fatalf("expected standard evidence-source priority %q, got %q", evidenceSourceTenantPod, rep.Annotations[EvidenceSourceAnnotation])
	}
	wantJobSetID := DeriveFailoverID(&corev1.Pod{
		Namespace: v5TestNSMLProd,
		Labels:    map[string]string{DefaultJobSetNameLabelKey: "llm-train"},
	}, nil)
	if rep.Annotations[FailoverVictimAnnotation] != wantJobSetID {
		t.Fatalf("expected JobSet failover victim ID %q, got %q", wantJobSetID, rep.Annotations[FailoverVictimAnnotation])
	}
}

func TestO1B34B35B36FailoverIndexConcurrencyConflictRetryAndWebhook(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 15, 0, 0, 0, time.UTC)

	badNode := makeReadyNode(v5TestNodeBad, "az-1", corev1.Taint{
		Key: DefaultUnhealthyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule,
	})
	badNode.Annotations = map[string]string{
		QuarantinedAtAnnotation:  now.Format(time.RFC3339),
		FailoverVictimAnnotation: v5TestVictimID,
	}
	deletingSpare := makeReadyNode("v5-gn-spare-del", "az-1", corev1.Taint{
		Key: DefaultStandbyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule,
	})
	deletingSpare.DeletionTimestamp = &metav1.Time{Time: now}
	deletingSpare.Finalizers = []string{"test/hold"}

	exemptSpare := makeReadyNode("v5-gn-spare-exempt", "az-1", corev1.Taint{
		Key: DefaultStandbyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule,
	})
	exemptSpare.Annotations = map[string]string{ExemptAnnotation: annotationValueTrue}

	goodSpare := makeReadyNode(v5TestNodeSpare, "az-1", corev1.Taint{
		Key: DefaultStandbyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule,
	})

	idx := NewFailoverNodeIndex(
		DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey, DefaultStandbyTaintKey, DefaultReservedTaintKey,
		DefaultFailoverMatchNodeLabels(), DefaultFailoverTopologyLabels(),
	)
	for _, n := range []*corev1.Node{badNode, deletingSpare, exemptSpare, goodSpare} {
		idx.OnAdd(n, false)
	}

	// Simulate NodeDrainReconciler causing a Conflict on the first 2 patches to badNode.
	var badNodePatchAttempts atomic.Int32
	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(badNode, deletingSpare, exemptSpare, goodSpare).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if obj.GetName() == v5TestNodeBad && badNodePatchAttempts.Add(1) <= 2 {
					return apierrors.NewConflict(schema.GroupResource{Resource: v5TestNodeRes}, v5TestNodeBad, errors.New("concurrent drain"))
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		}).Build()

	notifier := &v5RecordingNotifier{}
	rec := &StandbyFailoverReconciler{
		Client:              c,
		NodeIndex:           idx,
		Notifier:            notifier,
		MatchNodeLabels:     DefaultFailoverMatchNodeLabels(),
		TopologyMatchLabels: DefaultFailoverTopologyLabels(),
		Now:                 func() time.Time { return now },
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: v5TestNodeBad}); err != nil {
		t.Fatalf("reconcile unhealthy node with transient badNode conflict: %v", err)
	}
	if badNodePatchAttempts.Load() != 3 {
		t.Fatalf("expected 3 attempts to markBadNodeAllocated on Conflict, got %d", badNodePatchAttempts.Load())
	}

	var gotSpare, gotBad corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: v5TestNodeSpare}, &gotSpare); err != nil {
		t.Fatal(err)
	}
	if val, ok := TaintValue(&gotSpare, DefaultReservedTaintKey); !ok || val != v5TestVictimID {
		t.Fatalf("expected goodSpare reserved for victim, got taints=%+v", gotSpare.Spec.Taints)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: v5TestNodeBad}, &gotBad); err != nil {
		t.Fatal(err)
	}
	if gotBad.Annotations[FailoverAllocatedAnnotation] != now.Format(time.RFC3339)+":"+v5TestNodeSpare {
		t.Fatalf("unexpected FailoverAllocatedAnnotation=%q", gotBad.Annotations[FailoverAllocatedAnnotation])
	}

	// Verify O(1) crash-recovery lookup works via NodeIndex.
	if sp, owner, ok := idx.FindReservedForBadNode(v5TestNodeBad + "/" + now.Format(time.RFC3339)); !ok || sp != v5TestNodeSpare || owner != v5TestVictimID {
		t.Fatalf("expected O(1) FindReservedForBadNode hit, got (%q, %q, %v)", sp, owner, ok)
	}

	// Second unhealthy node with zero remaining spares triggers StandbyUnavailable webhook.
	badNode2 := makeReadyNode("v5-gn-bad-2", "az-1", corev1.Taint{
		Key: DefaultUnhealthyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule,
	})
	badNode2.Annotations = map[string]string{
		QuarantinedAtAnnotation:  now.Format(time.RFC3339),
		FailoverVictimAnnotation: "1111222233334444",
	}
	if err := c.Create(context.Background(), badNode2); err != nil {
		t.Fatal(err)
	}
	if res, err := rec.Reconcile(context.Background(), ctrl.Request{Name: badNode2.Name}); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("expected StandbyUnavailable requeue, got res=%+v err=%v", res, err)
	}
	if notifier.count(notify.EventStandbyUnavailable) != 1 {
		t.Fatalf("expected 1 StandbyUnavailable webhook event, got %d", notifier.count(notify.EventStandbyUnavailable))
	}

	// Concurrent Verify refill reservation prevents overshooting target=1 across 2 recovering nodes.
	idx.DeleteNode(v5TestNodeSpare)
	rec1 := makeReadyNode("v5-rec-1", "az-1")
	rec2 := makeReadyNode("v5-rec-2", "az-1")
	ok1, err := rec.ShouldRefillStandby(context.Background(), rec1, 1)
	if err != nil || !ok1 {
		t.Fatalf("expected first recovering node to reserve refill slot, ok=%v err=%v", ok1, err)
	}
	ok2, err := rec.ShouldRefillStandby(context.Background(), rec2, 1)
	if err != nil || ok2 {
		t.Fatalf("expected second concurrent recovering node blocked from overshooting target=1, ok=%v err=%v", ok2, err)
	}
	rec.ReleaseStandbyRefill(rec1.Name)
	ok2After, err := rec.ShouldRefillStandby(context.Background(), rec2, 1)
	if err != nil || !ok2After {
		t.Fatalf("expected second node allowed after first refill reservation released, ok=%v err=%v", ok2After, err)
	}
}

func TestO3F7B37VictimTrackerShardNodeDeleteAndPruning(t *testing.T) {
	now := time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)
	tracker := NewNodeVictimTracker(nil, nil, 5*time.Minute)
	tracker.nowFn = func() time.Time { return now }

	shard := ShardConfig{ID: 0, Count: 2}
	tracker.SetShard(shard)
	var ownedName, foreignName string
	for i := range 64 {
		cand := "v5-shard-n-" + string(rune('a'+(i%26))) + string(rune('0'+(i/26)))
		if ownedName == "" && shard.OwnsNode(cand) {
			ownedName = cand
		}
		if foreignName == "" && !shard.OwnsNode(cand) {
			foreignName = cand
		}
	}

	ctrlTrue := true
	owner := &metav1.OwnerReference{Kind: jobKind, Name: "j1", UID: "u1", Controller: &ctrlTrue}
	ownedPod := gpuPod("ml", "p-owned", ownedName, "uid-owned", 8, map[string]string{DefaultTrainTaskLabelKey: "t-owned"}, owner)
	foreignPod := gpuPod("ml", "p-foreign", foreignName, "uid-foreign", 8, map[string]string{DefaultTrainTaskLabelKey: "t-foreign"}, owner)

	// Shard-aware failover transform strips foreign-shard pods completely.
	tr := NewShardAwareFailoverPodTransform(v5TestDiagNS, shard, DefaultFailoverStableOwnerLabelKeys(), DefaultFailoverTargetResources())
	trForeignObj, err := tr(foreignPod.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	trForeign := trForeignObj.(*corev1.Pod)
	if trForeign.Spec.NodeName != "" || len(trForeign.Labels) != 0 || len(trForeign.Spec.Containers) != 0 {
		t.Fatalf("expected foreign shard pod stripped to minimal shell, got %+v", trForeign)
	}

	tracker.ObservePod(ownedPod)
	tracker.ObservePod(foreignPod)
	if _, ok := tracker.VictimForNode(foreignName, now); ok {
		t.Fatal("expected foreign shard node ignored by NodeVictimTracker")
	}
	if _, ok := tracker.VictimForNode(ownedName, now); !ok {
		t.Fatal("expected owned shard node tracked by NodeVictimTracker")
	}

	// Unchanged active pod update hits fast RLock path cleanly.
	tracker.ObservePod(ownedPod.DeepCopy())
	if !tracker.HasActiveWorkloadPods(ownedName) {
		t.Fatal("expected owned node still marked active")
	}

	// NodeDeleteHandler cleans up all cached entries for deleted node.
	tracker.NodeDeleteHandler().OnDelete(&corev1.Node{Name: ownedName})
	if _, ok := tracker.VictimForNode(ownedName, now); ok || tracker.HasActiveWorkloadPods(ownedName) {
		t.Fatal("expected NodeDeleteHandler to purge victim and workload state for deleted node")
	}
}

func TestS2O4FailoverTemplateWebhookTopLevelOptOut(t *testing.T) {
	h := &FailoverTemplateHandler{Defaulter: &FailoverPodDefaulter{}}
	optedOutJob := []byte(`{
		"apiVersion": "batch/v1",
		"kind": "Job",
		"metadata": {"name": "optout-job", "namespace": "ml", "labels": {"scclabs.dev/failover-eligible": "false"}},
		"spec": {
			"template": {
				"metadata": {"labels": {"training.scclabs.dev/task": "alpha"}},
				"spec": {"containers": [{"name": "c", "image": "busybox", "resources": {"limits": {"nvidia.com/gpu": "8"}}}]}
			}
		}
	}`)
	resp := h.Handle(context.Background(), admission.Request{
		Namespace: "ml",
		Kind:      metav1.GroupVersionKind{Group: batchv1.GroupName, Version: "v1", Kind: "Job"},
		Object:    runtime.RawExtension{Raw: optedOutJob},
	})
	if !resp.Allowed || len(resp.Patches) != 0 {
		t.Fatalf("expected top-level failover-eligible=false Job skipped, got allowed=%v patches=%+v", resp.Allowed, resp.Patches)
	}
}

func TestF2B38B39B40B41DiagnosticDeletionTimeoutBudgetAndVerifyStatus(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 22, 16, 30, 0, 0, time.UTC)

	t.Run("B39 report deletion retains finalizer while Job delete fails transiently", func(t *testing.T) {
		node := makeNode("v5-del-node")
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		job := &batchv1.Job{
			Name:      "diag-v5-del-rep",
			Namespace: v5TestDiagNS,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				NodeLabel:      node.Name,
			},
			Annotations: map[string]string{NodeNameAnnotation: node.Name},
		}
		rep := &nhv1alpha1.NodeReport{
			Name:              "v5-del-rep",
			Finalizers:        []string{ReportFinalizer},
			DeletionTimestamp: &metav1.Time{Time: now},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: node.Name,
				Severity: nhv1alpha1.SeveritySuspected,
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: v5TestDiagNS + "/" + job.Name,
			},
		}
		var failDelete atomic.Bool
		failDelete.Store(true)
		c := fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(node, job, rep).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if _, isJob := obj.(*batchv1.Job); isJob && failDelete.Load() {
						return errors.New("transient apiserver error")
					}
					return cl.Delete(ctx, obj, opts...)
				},
			}).Build()
		store := NewStaticPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		})
		rec := &NodeReportReconciler{Client: c, Policies: store, DiagnosticNamespace: v5TestDiagNS, Now: func() time.Time { return now }}

		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err == nil {
			t.Fatal("expected Reconcile error when diagnostic Job deletion fails transiently")
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if !controllerutil.ContainsFinalizer(&gotRep, ReportFinalizer) {
			t.Fatal("expected ReportFinalizer retained until diagnostic Job deletion succeeds")
		}

		failDelete.Store(false)
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatalf("expected second deletion reconcile to succeed, got: %v", err)
		}
		var gotJob batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: v5TestDiagNS, Name: job.Name}, &gotJob); !apierrors.IsNotFound(err) {
			t.Fatalf("expected diagnostic Job deleted, got err=%v", err)
		}
	})

	t.Run("B40 L3 failure escalation enforces QuarantineBudget if suspected taint was removed", func(t *testing.T) {
		n1 := makeNode("v5-b40-n1") // NOT holding suspected taint (operator removed it mid-diagnosis)
		n2 := makeNode("v5-b40-n2")
		EnsureTaint(n2, DefaultUnhealthyTaintKey, TaintValueTrue) // already consumes 1/1 budget

		job := &batchv1.Job{
			Name:      "diag-v5-b40-rep",
			Namespace: v5TestDiagNS,
			Labels:    map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: n1.Name},
			Annotations: map[string]string{
				NodeNameAnnotation: n1.Name,
			},
			Status: batchv1.JobStatus{
				Failed:     1,
				Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}},
			},
		}
		pod := makeDiagPod(v5TestDiagNS, job.Name, corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: diagnosticContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:  1,
						Reason:    "Error",
						StartedAt: metav1.NewTime(now.Add(-time.Minute)),
					},
				},
			}},
		}, now.Add(-2*time.Minute))
		rep := &nhv1alpha1.NodeReport{
			Name: "v5-b40-rep",
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: n1.Name,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   "SlowNode",
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:               nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob:       v5TestDiagNS + "/" + job.Name,
				DiagnosticStartedAt: &metav1.Time{Time: now.Add(-time.Minute)},
			},
		}

		c := fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(n1, n2, job, pod, rep).Build()
		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		tracker.UpdateNode(n1)
		tracker.UpdateNode(n2)
		store := NewPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image: v5TestDiagImage,
			},
		}, tracker)
		rec := &NodeReportReconciler{Client: c, Policies: store, DiagnosticNamespace: v5TestDiagNS, Now: func() time.Time { return now }}

		res, err := rec.Reconcile(context.Background(), ctrl.Request{Name: rep.Name})
		if err != nil || res.RequeueAfter == 0 {
			t.Fatalf("expected budget block requeue, got res=%+v err=%v", res, err)
		}
		var gotN1 corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: n1.Name}, &gotN1); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotN1, DefaultUnhealthyTaintKey) {
			t.Fatal("L3 failure escalation bypassed QuarantineBudget when suspected taint was absent")
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.Phase != nhv1alpha1.ReportPhaseBlockedByBudget {
			t.Fatalf("expected phase BlockedByBudget, got %s", gotRep.Status.Phase)
		}
	})

	t.Run("B38 Inconclusive persists manual annotation before deleting Job on Conflict", func(t *testing.T) {
		node := makeNode("v5-b38-n1")
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		job := &batchv1.Job{
			Name:              "diag-v5-b38-rep",
			Namespace:         v5TestDiagNS,
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
			Labels:            map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: node.Name},
			Annotations:       map[string]string{NodeNameAnnotation: node.Name},
		}
		pod := makeDiagPod(v5TestDiagNS, job.Name, corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  diagnosticContainerName,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "InvalidImageName"}},
			}},
		}, now.Add(-time.Minute))
		rep := &nhv1alpha1.NodeReport{
			Name:       "v5-b38-rep",
			Finalizers: []string{ReportFinalizer},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: node.Name,
				Severity: nhv1alpha1.SeverityConfirmed,
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: v5TestDiagNS + "/" + job.Name,
			},
		}
		var failPatch atomic.Bool
		failPatch.Store(true)
		c := fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(node, job, pod, rep).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if obj.GetName() == node.Name && failPatch.Load() {
						return apierrors.NewConflict(schema.GroupResource{Resource: v5TestNodeRes}, node.Name, errors.New("conflict"))
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			}).Build()
		store := NewStaticPolicyStore(ResolvedPolicy{
			Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{Image: v5TestDiagImage},
		})
		rec := &NodeReportReconciler{Client: c, Policies: store, DiagnosticNamespace: v5TestDiagNS, Now: func() time.Time { return now }}

		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err == nil {
			t.Fatal("expected Conflict error from Node patch")
		}
		// Job must STILL exist because Node patch failed first!
		var stillJob batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: v5TestDiagNS, Name: job.Name}, &stillJob); err != nil {
			t.Fatalf("expected diagnostic Job NOT deleted before manual-intervention annotation persisted: %v", err)
		}

		failPatch.Store(false)
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatalf("retry reconcile failed: %v", err)
		}
		var gotJob batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: v5TestDiagNS, Name: job.Name}, &gotJob); !apierrors.IsNotFound(err) {
			t.Fatalf("expected diagnostic Job deleted after annotation persisted, err=%v", err)
		}
	})

	t.Run("B41 reconcileVerify preserves ObservedGeneration when adding Finalizer", func(t *testing.T) {
		node := makeNode("v5-b41-n1")
		EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
		rep := &nhv1alpha1.NodeReport{
			Name:       "v5-b41-verify",
			Generation: 3,
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: node.Name,
				Action:   nhv1alpha1.ActionVerify,
				Reason:   "PostRepairVerify",
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(node, rep).Build()
		store := NewStaticPolicyStore(ResolvedPolicy{
			Budget:         QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{Image: v5TestDiagImage},
		})
		rec := &NodeReportReconciler{Client: c, Policies: store, DiagnosticNamespace: v5TestDiagNS, Now: func() time.Time { return now }}
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatalf("reconcileVerify: %v", err)
		}
		var gotRep nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &gotRep); err != nil {
			t.Fatal(err)
		}
		if gotRep.Status.ObservedGeneration != 3 {
			t.Fatalf("expected ObservedGeneration=3 preserved across Finalizer update, got %d", gotRep.Status.ObservedGeneration)
		}
	})
}

func TestF5B43PolicyInheritanceAndSecurityCloning(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 10,
			MinAllowed:          1,
			MaxSuspectedPercent: new(5),
			MaxSuspectedMin:     3,
		},
		DefaultProfile: DiagnosticProfileConfig{
			Image:            v5TestDiagImage,
			ImagePullSecrets: []string{"global-regcred"},
			CPULimit:         "2",
			MemoryLimit:      "2Gi",
			TmpSizeLimit:     DefaultTmpSizeLimit,
		},
	})
	prefixes := []string{"/mnt/diag"}
	store.SetSecurityConfig(PolicySecurityConfig{AllowedHostPathPrefixes: prefixes})
	prefixes[0] = "/etc" // mutate caller slice; store must have cloned it

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "v5-inherit-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Budget: &nhv1alpha1.BudgetSpec{
				MaxSuspectedPercent: new(int32(0)), // explicit freeze; must NOT inherit global MaxSuspectedMin=3
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "p1",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:            "p1",
					Image:           v5TestDiagImage,
					StorageTestPath: v5TestFioPath,
				}},
			},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatalf("UpsertPolicy: %v", err)
	}
	eff, ok := store.ResolveForNode(makeNode("any-node"))
	if !ok {
		t.Fatal("expected policy matched")
	}
	if eff.Budget.MaxSuspectedMin != 0 {
		t.Fatalf("expected MaxSuspectedMin reset to 0 when MaxSuspectedPercent explicitly overridden, got %d", eff.Budget.MaxSuspectedMin)
	}
	if len(eff.DefaultProfile.ImagePullSecrets) != 1 || eff.DefaultProfile.ImagePullSecrets[0] != "global-regcred" {
		t.Fatalf("expected profile to inherit global ImagePullSecrets, got %v", eff.DefaultProfile.ImagePullSecrets)
	}

	// Policy setting maxSuspectedPercent > inherited global maxUnhealthyPercent (10) must fail compile.
	badPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "v5-bad-sus-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Budget: &nhv1alpha1.BudgetSpec{
				MaxSuspectedPercent: new(int32(25)),
			},
		},
	}
	if err := store.UpsertPolicy(badPol); err == nil {
		t.Fatal("expected error when policy maxSuspectedPercent exceeds inherited maxUnhealthyPercent")
	}

	// Verify Drain EventPredicate short-circuits heartbeat when labels unchanged.
	drainRec := &NodeDrainReconciler{Policies: store}
	pred := drainRec.EventPredicate()
	nOld := makeNode("v5-drain-pred")
	EnsureTaint(nOld, DefaultUnhealthyTaintKey, TaintValueTrue)
	nNew := nOld.DeepCopy()
	nNew.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if pred.Update(event.UpdateEvent{ObjectOld: nOld, ObjectNew: nNew}) {
		t.Fatal("expected Drain EventPredicate to ignore steady-state heartbeat when labels unchanged")
	}
}
