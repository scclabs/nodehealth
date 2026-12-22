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
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	testControllerTraining = "training"
	testNodeGPU02          = "gpu-node-02"
	testCustomAgent        = "custom-agent"
)

func newEventBridgeTestScheme(t *testing.T) *runtime.Scheme {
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

func newEventBridgePolicyStore(poolSel labels.Selector, nodes ...*corev1.Node) *PolicyStore {
	tracker := NewPoolTracker(poolSel, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	tracker.SetBudgetParams(5, 1)
	for _, n := range nodes {
		tracker.OnAdd(n, false)
	}
	return NewPolicyStore(ResolvedPolicy{
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 5,
			MinAllowed:          1,
			PoolSelector:        poolSel,
			Tracker:             tracker,
		},
	}, tracker)
}

func makeTrainingSuspectedEvent(ns, name, uid, taskName, nodeName, note string, eventTime time.Time) *eventsv1.Event {
	return &eventsv1.Event{
		Namespace:           ns,
		Name:                name,
		UID:                 types.UID(uid),
		CreationTimestamp:   metav1.NewTime(eventTime),
		EventTime:           metav1.NewMicroTime(eventTime),
		Type:                corev1.EventTypeWarning,
		Reason:              SuspectedNodeFaultEventReason,
		Action:              SuspectedNodeFaultEventReason,
		ReportingController: testControllerTraining,
		Regarding: corev1.ObjectReference{
			APIVersion: "training.scclabs.dev/v1alpha1",
			Kind:       "TrainTask",
			Namespace:  ns,
			Name:       taskName,
			UID:        types.UID("task-uid-" + taskName),
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       kindNode,
			Name:       nodeName,
		},
		Note: note,
	}
}

func TestEventBridgeCreatesReportFromTrainingEventAndDeduplicates(t *testing.T) {
	s := newEventBridgeTestScheme(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	gpuNode := &corev1.Node{
		Name:   "gpu-node-01",
		Labels: map[string]string{testPoolGPU: annotationValueTrue},
	}
	ev1 := makeTrainingSuspectedEvent(
		"ml",
		"llama3.18001",
		"ev-uid-1",
		"llama3",
		"gpu-node-01",
		"node=gpu-node-01 source=training reason=SuspectedHardwareOrCommFault run=1 round=2: Xid 79 fallen off bus",
		now.Add(-2*time.Minute),
	)
	// Second event from the SAME task on the SAME node must be deduplicated while first report is active.
	ev1DupTask := makeTrainingSuspectedEvent(
		"ml",
		"llama3.18002",
		"ev-uid-1-dup",
		"llama3",
		"gpu-node-01",
		"node=gpu-node-01 source=training reason=SuspectedHardwareOrCommFault run=1 round=3: Xid 79 again",
		now.Add(-1*time.Minute),
	)
	// Second distinct task on the SAME node must produce a second NodeReport for L2 aggregation.
	ev2 := makeTrainingSuspectedEvent(
		"ml",
		"qwen3.18003",
		"ev-uid-2",
		"qwen3",
		"gpu-node-01",
		"node=gpu-node-01 source=training reason=StartupTimeout run=1 round=1: pod unready",
		now.Add(-30*time.Second),
	)

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(gpuNode, ev1, ev1DupTask, ev2).
		WithIndex(&nhv1alpha1.NodeReport{}, NodeNameIndexField, ExtractNodeReportNodeName).
		Build()

	poolSel := labels.SelectorFromSet(labels.Set{testPoolGPU: annotationValueTrue})
	rec := &EventBridgeReconciler{
		Client:       c,
		Policies:     newEventBridgePolicyStore(poolSel, gpuNode),
		MaxEventAge:  DefaultEventBridgeMaxAge,
		UseNodeIndex: true,
		Now:          func() time.Time { return now },
	}

	ctx := context.Background()
	if _, err := rec.Reconcile(ctx, ctrl.Request{Namespace: "ml", Name: ev1.Name}); err != nil {
		t.Fatalf("reconcile ev1: %v", err)
	}
	// Re-reconciling the exact same event must be idempotent.
	if _, err := rec.Reconcile(ctx, ctrl.Request{Namespace: "ml", Name: ev1.Name}); err != nil {
		t.Fatalf("reconcile ev1 repeat: %v", err)
	}
	// Duplicate task on same node while active must be skipped.
	if _, err := rec.Reconcile(ctx, ctrl.Request{Namespace: "ml", Name: ev1DupTask.Name}); err != nil {
		t.Fatalf("reconcile ev1DupTask: %v", err)
	}
	// Distinct task on same node must create a second NodeReport.
	if _, err := rec.Reconcile(ctx, ctrl.Request{Namespace: "ml", Name: ev2.Name}); err != nil {
		t.Fatalf("reconcile ev2: %v", err)
	}

	var reports nhv1alpha1.NodeReportList
	if err := c.List(ctx, &reports); err != nil {
		t.Fatal(err)
	}
	if len(reports.Items) != 2 {
		t.Fatalf("expected 2 NodeReports (2 distinct tasks), got %d: %+v", len(reports.Items), reports.Items)
	}

	byTask := make(map[string]nhv1alpha1.NodeReport, 2)
	for _, rep := range reports.Items {
		if rep.Spec.Severity != nhv1alpha1.SeveritySuspected {
			t.Fatalf("report %s severity = %q, want Suspected", rep.Name, rep.Spec.Severity)
		}
		if rep.Spec.Action != nhv1alpha1.ActionReport {
			t.Fatalf("report %s action = %q, want Report", rep.Name, rep.Spec.Action)
		}
		if rep.Spec.SkipDiagnostic {
			t.Fatalf("report %s skipDiagnostic = true, want false", rep.Name)
		}
		if errs := validation.IsDNS1123Label(rep.Name); len(errs) > 0 {
			t.Fatalf("report name %q invalid DNS-1123 label: %v", rep.Name, errs)
		}
		byTask[rep.Spec.TaskRef] = rep
	}

	r1, ok := byTask["ml/llama3"]
	if !ok {
		t.Fatalf("missing report for taskRef ml/llama3: %+v", byTask)
	}
	if r1.Spec.Reason != "SuspectedHardwareOrCommFault" || r1.Spec.Source != testControllerTraining {
		t.Fatalf("unexpected r1 fields: reason=%q source=%q", r1.Spec.Reason, r1.Spec.Source)
	}
	if r1.Annotations[SourceEventAnnotation] != "ml/llama3.18001" || r1.Annotations[SourceEventUIDAnnotation] != "ev-uid-1" {
		t.Fatalf("unexpected r1 annotations: %+v", r1.Annotations)
	}

	r2, ok := byTask["ml/qwen3"]
	if !ok {
		t.Fatalf("missing report for taskRef ml/qwen3: %+v", byTask)
	}
	if r2.Spec.Reason != "StartupTimeout" || r2.Spec.Source != testControllerTraining {
		t.Fatalf("unexpected r2 fields: reason=%q source=%q", r2.Spec.Reason, r2.Spec.Source)
	}
}

func TestEventBridgeFallbackFreeformAndDirectNodeEvent(t *testing.T) {
	s := newEventBridgeTestScheme(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	gpuNode := &corev1.Node{Name: testNodeGPU02}

	// Freeform note emitted directly on a Node (no workload Regarding, legacy source component).
	directEv := &eventsv1.Event{
		Namespace:         "default",
		Name:              testNodeGPU02 + ".18001",
		UID:               types.UID("direct-uid-1"),
		CreationTimestamp: metav1.NewTime(now),
		EventTime:         metav1.NewMicroTime(now),
		Type:              corev1.EventTypeWarning,
		Reason:            SuspectedNodeFaultEventReason,
		DeprecatedSource:  corev1.EventSource{Component: testCustomAgent},
		Regarding: corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       kindNode,
			Name:       testNodeGPU02,
		},
		Note: "NCCL Watchdog timeout:\n\trank 3 stuck on IB link",
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(gpuNode, directEv).Build()
	rec := &EventBridgeReconciler{
		Client:      c,
		Policies:    newEventBridgePolicyStore(nil, gpuNode),
		MaxEventAge: DefaultEventBridgeMaxAge,
		Now:         func() time.Time { return now },
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{
		Namespace: "default", Name: directEv.Name,
	}); err != nil {
		t.Fatalf("reconcile directEv: %v", err)
	}

	var reports nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatal(err)
	}
	if len(reports.Items) != 1 {
		t.Fatalf("expected 1 report, got %d", len(reports.Items))
	}
	got := reports.Items[0]
	if got.Spec.NodeName != testNodeGPU02 {
		t.Fatalf("nodeName = %q, want %s", got.Spec.NodeName, testNodeGPU02)
	}
	if got.Spec.TaskRef != "" {
		t.Fatalf("expected empty taskRef for direct Node event, got %q", got.Spec.TaskRef)
	}
	if got.Spec.Reason != SuspectedNodeFaultEventReason {
		t.Fatalf("reason = %q, want %s", got.Spec.Reason, SuspectedNodeFaultEventReason)
	}
	if got.Spec.Source != testCustomAgent {
		t.Fatalf("source = %q, want %s", got.Spec.Source, testCustomAgent)
	}
	if strings.ContainsAny(got.Spec.Evidence, "\n\t") {
		t.Fatalf("expected control characters stripped from evidence, got %q", got.Spec.Evidence)
	}
}

func TestEventBridgeGuardrailsAllowlistsStalenessAndNodeEligibility(t *testing.T) {
	s := newEventBridgeTestScheme(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	poolNode := &corev1.Node{Name: "gpu-01", Labels: map[string]string{testPoolGPU: annotationValueTrue}}
	cpNode := &corev1.Node{Name: "cp-01", Labels: map[string]string{testPoolGPU: annotationValueTrue, controlPlaneRoleLabel: ""}}
	exemptNode := &corev1.Node{
		Name:        "gpu-exempt",
		Labels:      map[string]string{testPoolGPU: annotationValueTrue},
		Annotations: map[string]string{ExemptAnnotation: annotationValueTrue},
	}
	outOfPoolNode := &corev1.Node{Name: "cpu-01"}
	unhealthyNode := &corev1.Node{
		Name:   "gpu-bad",
		Labels: map[string]string{testPoolGPU: annotationValueTrue},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: DefaultUnhealthyTaintKey, Value: TaintValueTrue, Effect: corev1.TaintEffectNoSchedule}},
		},
	}

	cases := []struct {
		name string
		ev   *eventsv1.Event
	}{
		{
			name: "wrong type Normal",
			ev: func() *eventsv1.Event {
				e := makeTrainingSuspectedEvent("ml", "e-normal", "u1", "t1", "gpu-01", "x", now)
				e.Type = corev1.EventTypeNormal
				return e
			}(),
		},
		{
			name: "wrong reason",
			ev: func() *eventsv1.Event {
				e := makeTrainingSuspectedEvent("ml", "e-reason", "u2", "t1", "gpu-01", "x", now)
				e.Reason = "BackOff"
				return e
			}(),
		},
		{
			name: "missing node target",
			ev: func() *eventsv1.Event {
				e := makeTrainingSuspectedEvent("ml", "e-nonode", "u3", "t1", "gpu-01", "x", now)
				e.Related = &corev1.ObjectReference{Kind: "Pod", Namespace: "ml", Name: "p1"}
				return e
			}(),
		},
		{
			name: "invalid DNS node name",
			ev:   makeTrainingSuspectedEvent("ml", "e-badnode", "u4", "t1", "BAD_NODE/1", "x", now),
		},
		{
			name: "stale event beyond MaxEventAge",
			ev:   makeTrainingSuspectedEvent("ml", "e-stale", "u5", "t1", "gpu-01", "x", now.Add(-31*time.Minute)),
		},
		{
			name: "disallowed controller",
			ev: func() *eventsv1.Event {
				e := makeTrainingSuspectedEvent("ml", "e-ctrl", "u6", "t1", "gpu-01", "x", now)
				e.ReportingController = "untrusted-controller"
				return e
			}(),
		},
		{
			name: "disallowed kind",
			ev: func() *eventsv1.Event {
				e := makeTrainingSuspectedEvent("ml", "e-kind", "u7", "t1", "gpu-01", "x", now)
				e.Regarding.Kind = "Pod"
				return e
			}(),
		},
		{
			name: "disallowed namespace",
			ev:   makeTrainingSuspectedEvent("untrusted-ns", "e-ns", "u8", "t1", "gpu-01", "x", now),
		},
		{
			name: "nonexistent node blocked before report creation",
			ev:   makeTrainingSuspectedEvent("ml", "e-ghost", "u9", "t1", "ghost-node-99", "x", now),
		},
		{
			name: "control-plane node protected",
			ev:   makeTrainingSuspectedEvent("ml", "e-cp", "u10", "t1", "cp-01", "x", now),
		},
		{
			name: "exempt node skipped",
			ev:   makeTrainingSuspectedEvent("ml", "e-exempt", "u11", "t1", "gpu-exempt", "x", now),
		},
		{
			name: "out-of-pool node skipped",
			ev:   makeTrainingSuspectedEvent("ml", "e-oop", "u12", "t1", "cpu-01", "x", now),
		},
		{
			name: "already unhealthy node skipped",
			ev:   makeTrainingSuspectedEvent("ml", "e-unhealthy", "u13", "t1", "gpu-bad", "x", now),
		},
	}

	objs := make([]client.Object, 0, 5+len(cases))
	objs = append(objs, poolNode, cpNode, exemptNode, outOfPoolNode, unhealthyNode)
	for _, tc := range cases {
		objs = append(objs, tc.ev)
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
	poolSel := labels.SelectorFromSet(labels.Set{testPoolGPU: annotationValueTrue})
	rec := &EventBridgeReconciler{
		Client:             c,
		Policies:           newEventBridgePolicyStore(poolSel, poolNode, cpNode, exemptNode, outOfPoolNode, unhealthyNode),
		AllowedControllers: []string{testControllerTraining},
		AllowedKinds:       []string{"TrainTask"},
		AllowedNamespaces:  []string{"ml"},
		MaxEventAge:        30 * time.Minute,
		Now:                func() time.Time { return now },
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := rec.Reconcile(context.Background(), ctrl.Request{
				Namespace: tc.ev.Namespace, Name: tc.ev.Name,
			}); err != nil {
				t.Fatalf("unexpected reconcile error: %v", err)
			}
		})
	}

	var reports nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatal(err)
	}
	if len(reports.Items) != 0 {
		t.Fatalf("expected 0 NodeReports across all rejected cases, got %d: %+v", len(reports.Items), reports.Items)
	}
}

func TestEventBridgeActiveCapAndTerminalReingestion(t *testing.T) {
	s := newEventBridgeTestScheme(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	gpuNode := &corev1.Node{Name: "gpu-cap-01"}

	// Terminal Cleared report for ml/task-1 must NOT block a fresh event from ml/task-1.
	clearedRep := &nhv1alpha1.NodeReport{
		Name: "old-cleared",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "gpu-cap-01",
			Severity: nhv1alpha1.SeveritySuspected,
			Action:   nhv1alpha1.ActionReport,
			TaskRef:  "ml/task-1",
			Reason:   testNCCLReason,
		},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseCleared},
	}

	// 4 events from 4 distinct tasks, with MaxActiveReportsPerNode capped at 4 (effective cap = max(4, minDistinctTasks+2=4) = 4).
	ev1 := makeTrainingSuspectedEvent("ml", "e1", "uid-1", "task-1", "gpu-cap-01", "note", now)
	ev2 := makeTrainingSuspectedEvent("ml", "e2", "uid-2", "task-2", "gpu-cap-01", "note", now)
	ev3 := makeTrainingSuspectedEvent("ml", "e3", "uid-3", "task-3", "gpu-cap-01", "note", now)
	ev4 := makeTrainingSuspectedEvent("ml", "e4", "uid-4", "task-4", "gpu-cap-01", "note", now)
	ev5 := makeTrainingSuspectedEvent("ml", "e5", "uid-5", "task-5", "gpu-cap-01", "note", now)

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(gpuNode, clearedRep, ev1, ev2, ev3, ev4, ev5).Build()
	rec := &EventBridgeReconciler{
		Client:                  c,
		Policies:                newEventBridgePolicyStore(nil, gpuNode),
		MaxEventAge:             DefaultEventBridgeMaxAge,
		MaxActiveReportsPerNode: 4,
		Now:                     func() time.Time { return now },
	}

	for _, ev := range []*eventsv1.Event{ev1, ev2, ev3, ev4, ev5} {
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{
			Namespace: ev.Namespace, Name: ev.Name,
		}); err != nil {
			t.Fatalf("reconcile %s: %v", ev.Name, err)
		}
	}

	var reports nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatal(err)
	}
	// 1 pre-existing Cleared + 4 active bridged reports (5th blocked by active cap).
	if len(reports.Items) != 5 {
		t.Fatalf("expected 5 total NodeReports (1 cleared + 4 capped active), got %d", len(reports.Items))
	}
}

func TestEventBridgeShardingPredicateAndCacheTransform(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	shard := ShardConfig{ID: 0, Count: 2}
	var ownedNode, foreignNode string
	for i := range 50 {
		candidate := "gpu-shard-node-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
		if shard.OwnsNode(candidate) && ownedNode == "" {
			ownedNode = candidate
		} else if !shard.OwnsNode(candidate) && foreignNode == "" {
			foreignNode = candidate
		}
		if ownedNode != "" && foreignNode != "" {
			break
		}
	}
	if ownedNode == "" || foreignNode == "" {
		t.Fatal("failed to find owned and foreign nodes for 2-shard test")
	}

	rec := &EventBridgeReconciler{Shard: shard}
	pred := rec.EventBridgePredicate()

	ownedEv := makeTrainingSuspectedEvent("ml", "ev-owned", "uid-owned", "t1", ownedNode, "node="+ownedNode+" reason=Xid: err", now)
	ownedEv.Labels = map[string]string{"extra": "strip-me"}
	ownedEv.Annotations = map[string]string{"ann": "strip-me"}

	foreignEv := makeTrainingSuspectedEvent("ml", "ev-foreign", "uid-foreign", "t1", foreignNode, "node="+foreignNode+" reason=Xid: err", now)

	if !pred.Create(event.CreateEvent{Object: ownedEv}) {
		t.Fatal("expected predicate to admit owned-shard SuspectedNodeFault Warning Event")
	}
	if pred.Create(event.CreateEvent{Object: foreignEv}) {
		t.Fatal("expected predicate to reject foreign-shard Event")
	}
	if pred.Update(event.UpdateEvent{ObjectOld: ownedEv, ObjectNew: ownedEv}) {
		t.Fatal("expected predicate to ignore Event updates")
	}

	transform := NewShardAwareEventTransform(shard)
	gotOwned, err := transform(ownedEv.DeepCopy())
	if err != nil {
		t.Fatalf("transform owned event: %v", err)
	}
	trOwned := gotOwned.(*eventsv1.Event)
	if trOwned.Labels != nil || trOwned.Annotations != nil || trOwned.Note == "" || trOwned.Related == nil {
		t.Fatalf("owned event transform did not strip metadata while preserving payload: %+v", trOwned)
	}

	gotForeign, err := transform(foreignEv.DeepCopy())
	if err != nil {
		t.Fatalf("transform foreign event: %v", err)
	}
	trForeign := gotForeign.(*eventsv1.Event)
	if trForeign.Note != "" || trForeign.Related != nil || trForeign.Regarding.Name != "" {
		t.Fatalf("foreign event transform did not minimize foreign shard payload: %+v", trForeign)
	}
}

func TestEventBridgeEvidenceSanitizationAndUnicodeTruncation(t *testing.T) {
	// 2500 multibyte UTF-8 runes + control chars must truncate cleanly to <= 2048 runes valid UTF-8.
	raw := strings.Repeat("故", 2500) + "\x00\x1b[31merr"
	got := sanitizeEvidence(raw, maxReportEvidLen)
	if !utf8.ValidString(got) {
		t.Fatalf("sanitized evidence is invalid UTF-8")
	}
	if utf8.RuneCountInString(got) != maxReportEvidLen {
		t.Fatalf("sanitized evidence rune count = %d, want %d", utf8.RuneCountInString(got), maxReportEvidLen)
	}
}

func TestEventBridgeForwardsEvidenceSourceAndIgnoresPatrolCap(t *testing.T) {
	s := newEventBridgeTestScheme(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	gpuNode := &corev1.Node{Name: "gpu-prov-01"}

	evTraining := makeTrainingSuspectedEvent("team-a", "t1.ev1", "uid-prov-1", "t1", "gpu-prov-01",
		"node=gpu-prov-01 source=training reason=PreflightHardwareFault: gpu missing", now)
	evTraining.Annotations = map[string]string{
		legacyTrainingEvidenceSourceAnnotation: "tenant-pod\n",
		"unrelated.io/noise":                   "drop-me",
	}

	evGeneric := makeTrainingSuspectedEvent("team-b", "t2.ev2", "uid-prov-2", "t2", "gpu-prov-01",
		"node=gpu-prov-01 source=training reason=PreflightCommFault: nccl slow", now)
	evGeneric.Annotations = map[string]string{
		genericEvidenceSourceAnnotation: testCustomAgent,
	}

	// Verify TransformEventForCache preserves evidence-source annotations while dropping noise.
	trObj, err := TransformEventForCache(evTraining.DeepCopy())
	if err != nil {
		t.Fatalf("TransformEventForCache: %v", err)
	}
	trEv := trObj.(*eventsv1.Event)
	if trEv.Annotations[legacyTrainingEvidenceSourceAnnotation] != "tenant-pod\n" {
		t.Fatalf("expected TransformEventForCache to preserve %s, got %+v", legacyTrainingEvidenceSourceAnnotation, trEv.Annotations)
	}
	if _, exists := trEv.Annotations["unrelated.io/noise"]; exists {
		t.Fatalf("expected TransformEventForCache to strip unrelated annotation, got %+v", trEv.Annotations)
	}

	// Active Patrol reports must NOT count toward active cap in EventBridgeReconciler.
	patrols := make([]client.Object, 0, 8)
	patrols = append(patrols, gpuNode, evTraining, evGeneric)
	for i := range 5 {
		patrols = append(patrols, &nhv1alpha1.NodeReport{
			Name: "active-patrol-" + string(rune('0'+i)),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: "gpu-prov-01",
				Action:   nhv1alpha1.ActionPatrol,
				Reason:   "IdlePatrol",
			},
			Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
		})
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(patrols...).Build()
	rec := &EventBridgeReconciler{
		Client:                  c,
		Policies:                newEventBridgePolicyStore(nil, gpuNode),
		MaxEventAge:             DefaultEventBridgeMaxAge,
		MaxActiveReportsPerNode: 4,
		Now:                     func() time.Time { return now },
	}

	for _, ev := range []*eventsv1.Event{evTraining, evGeneric} {
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Namespace: ev.Namespace, Name: ev.Name}); err != nil {
			t.Fatalf("reconcile %s: %v", ev.Name, err)
		}
	}

	var reports nhv1alpha1.NodeReportList
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatal(err)
	}
	byTask := map[string]nhv1alpha1.NodeReport{}
	for _, rep := range reports.Items {
		if rep.Spec.Action == nhv1alpha1.ActionReport {
			byTask[rep.Spec.TaskRef] = rep
		}
	}
	if len(byTask) != 2 {
		t.Fatalf("expected 2 bridged NodeReports despite 5 active Patrol reports, got %d", len(byTask))
	}
	if got := byTask["team-a/t1"].Annotations[EvidenceSourceAnnotation]; got != evidenceSourceTenantPod {
		t.Fatalf("team-a/t1 evidence-source = %q, want tenant-pod", got)
	}
	if got := byTask["team-b/t2"].Annotations[EvidenceSourceAnnotation]; got != testCustomAgent {
		t.Fatalf("team-b/t2 evidence-source = %q, want %s", got, testCustomAgent)
	}
}
