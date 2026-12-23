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
	"encoding/json"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

const (
	testFailoverSpareA = "gn-spare-a"
	testFailoverSts    = "StatefulSet"
	testFailoverJob    = "BatchJob"
	testFailoverTask   = "failover-train-alpha"
	testFailoverOptOut = "FALSE"
)

func gpuPod(ns, name, nodeName string, uid types.UID, gpus int64, labels map[string]string, owner *metav1.OwnerReference) *corev1.Pod {
	var owners []metav1.OwnerReference
	if owner != nil {
		owners = []metav1.OwnerReference{*owner}
	}
	res := corev1.ResourceList{}
	if gpus > 0 {
		res[corev1.ResourceName("nvidia.com/gpu")] = *resource.NewQuantity(gpus, resource.DecimalSI)
	}
	return &corev1.Pod{
		Namespace:         ns,
		Name:              name,
		UID:               uid,
		Labels:            labels,
		OwnerReferences:   owners,
		CreationTimestamp: metav1.NewTime(time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)),
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{{
				Name:  "main",
				Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{
					Requests: res,
					Limits:   res,
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func makeReadyNode(name, zone string, taints ...corev1.Taint) *corev1.Node {
	return &corev1.Node{
		Name: name,
		Labels: map[string]string{
			"nvidia.com/gpu.product":      "NVIDIA-GeForce-RTX-5090",
			"topology.kubernetes.io/zone": zone,
		},
		Spec: corev1.NodeSpec{Taints: taints},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}
}

func TestDeriveFailoverIDAllWorkloads(t *testing.T) {
	ctrlTrue := true
	rsOwner := &metav1.OwnerReference{Kind: "ReplicaSet", Name: "infer-rs-1", UID: "rs-uid-123", Controller: &ctrlTrue}
	stsOwner := &metav1.OwnerReference{Kind: testFailoverSts, Name: "devbox-01", UID: "sts-uid-456", Controller: &ctrlTrue}
	dsOwner := &metav1.OwnerReference{Kind: ownerKindDaemonSet, Name: "dcgm-exporter", UID: "ds-uid-789", Controller: &ctrlTrue}
	job1Owner := &metav1.OwnerReference{Kind: testFailoverJob, Name: "task-r1-worker-0", UID: "job-uid-1", Controller: &ctrlTrue}
	job2Owner := &metav1.OwnerReference{Kind: testFailoverJob, Name: "task-r2-worker-0", UID: "job-uid-2", Controller: &ctrlTrue}

	// TrainTask across two rounds (different Job/JobSet UIDs) derives identical ID and matches TaskRef fallback.
	ttRound1 := gpuPod("ml", "task-a-r1-0", "gn-1", "p1", 8, map[string]string{DefaultTrainTaskLabelKey: testFailoverTask}, job1Owner)
	ttRound2 := gpuPod("ml", "task-a-r2-0", "gn-2", "p2", 8, map[string]string{DefaultTrainTaskLabelKey: testFailoverTask}, job2Owner)
	id1 := DeriveFailoverID(ttRound1, nil)
	id2 := DeriveFailoverID(ttRound2, nil)
	if id1 == "" || len(id1) != 16 || id1 != id2 {
		t.Fatalf("expected identical 16-char TrainTask IDs across rounds, got %q vs %q", id1, id2)
	}
	if fallback := DeriveFailoverIDFromTaskRef("ml/"+testFailoverTask, nil); fallback != id1 {
		t.Fatalf("TaskRef fallback %q != pod ID %q", fallback, id1)
	}

	// Cross-namespace isolation: same task name in another namespace yields distinct ID.
	ttOtherNS := gpuPod("other-ns", "task-a-r1-0", "gn-1", "p3", 8, map[string]string{DefaultTrainTaskLabelKey: testFailoverTask}, job1Owner)
	if DeriveFailoverID(ttOtherNS, nil) == id1 {
		t.Fatal("expected distinct IDs across namespaces for same task name")
	}

	// LWS distributed inference derives stable ID from label.
	lws1 := gpuPod("infer", "qwen-0-0", "gn-1", "p4", 8, map[string]string{"leaderworkerset.sigs.k8s.io/name": "qwen-72b"}, rsOwner)
	lws2 := gpuPod("infer", "qwen-0-1", "gn-2", "p5", 8, map[string]string{"leaderworkerset.sigs.k8s.io/name": "qwen-72b"}, stsOwner)
	if DeriveFailoverID(lws1, nil) == "" || DeriveFailoverID(lws1, nil) != DeriveFailoverID(lws2, nil) {
		t.Fatalf("expected matching LWS IDs, got %q vs %q", DeriveFailoverID(lws1, nil), DeriveFailoverID(lws2, nil))
	}

	// Deployment (ReplicaSet) and StatefulSet derive from controller OwnerReference.UID.
	depID := DeriveFailoverID(gpuPod("infer", "vllm-abc", "gn-1", "p6", 1, nil, rsOwner), nil)
	stsID := DeriveFailoverID(gpuPod("dev", "devbox-0", "gn-1", "p7", 1, nil, stsOwner), nil)
	if depID == "" || stsID == "" || depID == stsID {
		t.Fatalf("expected non-empty distinct Deployment/StatefulSet IDs, got dep=%q sts=%q", depID, stsID)
	}

	// DaemonSet, bare orphan pod, and opt-out pod must return "".
	if got := DeriveFailoverID(gpuPod("kube-system", "dcgm-1", "gn-1", "p8", 0, nil, dsOwner), nil); got != "" {
		t.Fatalf("expected empty ID for DaemonSet pod, got %q", got)
	}
	if got := DeriveFailoverID(gpuPod("default", "bare-pod", "gn-1", "p9", 1, nil, nil), nil); got != "" {
		t.Fatalf("expected empty ID for bare pod, got %q", got)
	}
	optOut := gpuPod("dev", "local-devbox-0", "gn-1", "p10", 1, map[string]string{FailoverEligibleLabel: testFailoverOptOut}, stsOwner)
	if got := DeriveFailoverID(optOut, nil); got != "" {
		t.Fatalf("expected empty ID for opt-out pod, got %q", got)
	}
}

func TestFailoverPodWebhookInjectionAndIdempotency(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)

	defaulter := &FailoverPodDefaulter{}
	wh := NewFailoverPodWebhook(s, defaulter)

	ctrlTrue := true
	owner := &metav1.OwnerReference{Kind: testFailoverSts, Name: "devbox-a", UID: "sts-uid-a", Controller: &ctrlTrue}
	pod := gpuPod("", "devbox-a-0", "", "p1", 2, nil, owner)
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}

	resp := wh.Handle(context.Background(), admission.Request{
		Namespace: "dev-ns",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: raw},
	})
	if !resp.Allowed {
		t.Fatalf("expected webhook to allow pod, got %+v", resp.Result)
	}
	if len(resp.Patches) == 0 {
		t.Fatal("expected webhook to emit toleration patch for GPU pod")
	}

	// Verify idempotency: running Default twice adds only one toleration with matching derived ID.
	pod.Namespace = "dev-ns"
	if err := defaulter.Default(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if err := defaulter.Default(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if len(pod.Spec.Tolerations) != 1 {
		t.Fatalf("expected exactly 1 toleration after repeated Default, got %+v", pod.Spec.Tolerations)
	}
	wantID := DeriveFailoverID(pod, nil)
	gotTol := pod.Spec.Tolerations[0]
	if gotTol.Key != DefaultReservedTaintKey || gotTol.Value != wantID || gotTol.Effect != corev1.TaintEffectNoSchedule {
		t.Fatalf("unexpected toleration: %+v (want value %q)", gotTol, wantID)
	}

	// Non-GPU pod must be untouched.
	cpuPod := gpuPod("dev-ns", "cpu-app-0", "", "p2", 0, nil, owner)
	if err := defaulter.Default(context.Background(), cpuPod); err != nil {
		t.Fatal(err)
	}
	if len(cpuPod.Spec.Tolerations) != 0 {
		t.Fatalf("expected 0 tolerations on non-GPU pod, got %+v", cpuPod.Spec.Tolerations)
	}
}

func TestNodeVictimTrackerLifecycleAndRetention(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	tracker := NewNodeVictimTracker(nil, nil, 10*time.Minute)
	tracker.nowFn = func() time.Time { return now }

	ctrlTrue := true
	ownerSmall := &metav1.OwnerReference{Kind: "ReplicaSet", Name: "small", UID: "uid-small", Controller: &ctrlTrue}
	ownerBig := &metav1.OwnerReference{Kind: testFailoverSts, Name: "big", UID: "uid-big", Controller: &ctrlTrue}

	pSmall := gpuPod("ns", "small-0", "gn-1", "p-small", 2, nil, ownerSmall)
	pBig := gpuPod("ns", "big-0", "gn-1", "p-big", 6, nil, ownerBig)
	wantBig := DeriveFailoverID(pBig, nil)

	tracker.ObservePod(pSmall)
	tracker.ObservePod(pBig)

	// Primary winner must be the 6-GPU workload over the 2-GPU workload.
	if got, ok := tracker.VictimForNode("gn-1", now); !ok || got != wantBig {
		t.Fatalf("VictimForNode = (%q, %v), want (%q, true)", got, ok, wantBig)
	}
	if !tracker.HasActiveWorkloadPods("gn-1") || !tracker.HasClaimedPod("gn-1", wantBig) {
		t.Fatal("expected active workload and claimed pod true on gn-1")
	}

	// Delete small pod first, then abnormally delete big pod (simulating fast TrainTask JobSet deletion).
	tracker.DeletePod(pSmall)
	tracker.DeletePod(pBig)
	if tracker.HasActiveWorkloadPods("gn-1") {
		t.Fatal("expected no active workload pods after both deleted")
	}
	// Within 10m retention window, departed winner is still returned.
	now = now.Add(5 * time.Minute)
	if got, ok := tracker.VictimForNode("gn-1", now); !ok || got != wantBig {
		t.Fatalf("expected retained victim %q at +5m, got (%q, %v)", wantBig, got, ok)
	}
	// Past 10m retention window, victim expires.
	now = now.Add(6 * time.Minute)
	if got, ok := tracker.VictimForNode("gn-1", now); ok || got != "" {
		t.Fatalf("expected expired victim at +11m, got (%q, %v)", got, ok)
	}

	// Normal Succeeded completion must immediately clear victim (no false reservation on idle Patrol fault).
	pDone := gpuPod("ns", "done-0", "gn-2", "p-done", 8, nil, ownerBig)
	tracker.ObservePod(pDone)
	pDone.Status.Phase = corev1.PodSucceeded
	tracker.ObservePod(pDone)
	if got, ok := tracker.VictimForNode("gn-2", now); ok || got != "" {
		t.Fatalf("expected Succeeded pod to clear victim immediately, got (%q, %v)", got, ok)
	}
}

func TestStandbyFailoverReconcilerEndToEnd(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = nhv1alpha1.AddToScheme(s)

	now := time.Date(2026, 12, 22, 13, 0, 0, 0, time.UTC)
	ctrlTrue := true
	owner := &metav1.OwnerReference{Kind: testFailoverJob, Name: "tt-r1", UID: "job-1", Controller: &ctrlTrue}
	victimPod := gpuPod("ml", "train-x-0", "gn-bad", "pod-victim", 8, map[string]string{DefaultTrainTaskLabelKey: "train-x"}, owner)
	victimID := DeriveFailoverID(victimPod, nil)

	tracker := NewNodeVictimTracker(nil, nil, 10*time.Minute)
	tracker.nowFn = func() time.Time { return now }
	tracker.ObservePod(victimPod)
	// Simulate fast TrainTask JobSet deletion BEFORE nodehealth confirms unhealthy!
	tracker.DeletePod(victimPod)

	badNode := makeReadyNode("gn-bad", "zone-a", corev1.Taint{
		Key:    DefaultUnhealthyTaintKey,
		Value:  TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	})
	badNode.Annotations = map[string]string{
		QuarantinedAtAnnotation: now.UTC().Format(time.RFC3339),
	}
	spareWrongZone := makeReadyNode("gn-spare-b", "zone-b", corev1.Taint{
		Key:    DefaultStandbyTaintKey,
		Value:  TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	})
	spareRightZone := makeReadyNode(testFailoverSpareA, "zone-a", corev1.Taint{
		Key:    DefaultStandbyTaintKey,
		Value:  TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	})

	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(badNode, spareWrongZone, spareRightZone).Build()
	nodeIndex := NewFailoverNodeIndex(
		DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey, DefaultStandbyTaintKey, DefaultReservedTaintKey,
		DefaultFailoverMatchNodeLabels(), DefaultFailoverTopologyLabels(),
	)
	nodeIndex.UpdateNode(spareWrongZone)
	nodeIndex.UpdateNode(spareRightZone)

	rec := &StandbyFailoverReconciler{
		Client:              fc,
		VictimTracker:       tracker,
		NodeIndex:           nodeIndex,
		ReservationTTL:      10 * time.Minute,
		MatchNodeLabels:     DefaultFailoverMatchNodeLabels(),
		TopologyMatchLabels: DefaultFailoverTopologyLabels(),
		Now:                 func() time.Time { return now },
	}

	// Step 1: Reconcile confirmed unhealthy node -> reserves same-zone spare node exclusively for victimID.
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: "gn-bad"}); err != nil {
		t.Fatalf("reconcile gn-bad: %v", err)
	}
	var gotSpare corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: testFailoverSpareA}, &gotSpare); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotSpare, DefaultStandbyTaintKey) {
		t.Fatal("expected standby taint removed from reserved spare node")
	}
	if val, ok := TaintValue(&gotSpare, DefaultReservedTaintKey); !ok || val != victimID {
		t.Fatalf("expected reserved-for=%q taint on %s, got (%q, %v)", victimID, testFailoverSpareA, val, ok)
	}
	if gotSpare.Annotations[ReservedUntilAnnotation] == "" {
		t.Fatalf("expected reserved-until annotation set on %s", testFailoverSpareA)
	}
	// Wrong-zone spare must remain untouched standby.
	var gotWrong corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "gn-spare-b"}, &gotWrong); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotWrong, DefaultStandbyTaintKey) {
		t.Fatal("expected wrong-zone spare to stay standby")
	}

	// Step 2: Re-reconcile gn-bad is idempotent (must not reserve a second spare).
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: "gn-bad"}); err != nil {
		t.Fatalf("second reconcile gn-bad: %v", err)
	}

	// Step 3: Recovering TrainTask pod lands on spare -> reservation taint cleared (role swap).
	newPod := gpuPod("ml", "train-x-r2-0", testFailoverSpareA, "pod-recovered", 8, map[string]string{DefaultTrainTaskLabelKey: "train-x"}, owner)
	tracker.ObservePod(newPod)
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testFailoverSpareA}); err != nil {
		t.Fatalf("reconcile claimed %s: %v", testFailoverSpareA, err)
	}
	if err := fc.Get(context.Background(), client.ObjectKey{Name: testFailoverSpareA}, &gotSpare); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotSpare, DefaultReservedTaintKey) || HasTaint(&gotSpare, DefaultStandbyTaintKey) {
		t.Fatalf("expected claimed spare node to have no failover taints, got %+v", gotSpare.Spec.Taints)
	}
	if gotSpare.Annotations[ReservedUntilAnnotation] != "" {
		t.Fatal("expected reserved-until cleared after claim")
	}

	// Step 4: Verify refill check sees 0 standby in zone-a < target 1 -> ShouldRefillStandby returns true!
	needRefill, err := rec.ShouldRefillStandby(context.Background(), badNode, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !needRefill {
		t.Fatal("expected ShouldRefillStandby=true when zone-a standby count is 0 < target 1")
	}
}

func TestStandbyFailoverReservationExpirationAndSuspectedGuard(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = nhv1alpha1.AddToScheme(s)

	now := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)

	// Suspected-only node must NEVER allocate standby.
	suspectedNode := makeReadyNode("gn-sus", "zone-a", corev1.Taint{
		Key:    DefaultSuspectedTaintKey,
		Value:  TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	})
	suspectedNode.Annotations = map[string]string{FailoverVictimAnnotation: "deadbeef01234567"}

	// Expired reserved node must automatically return to standby.
	expiredSpare := makeReadyNode("gn-exp", "zone-a", corev1.Taint{
		Key:    DefaultReservedTaintKey,
		Value:  "deadbeef01234567",
		Effect: corev1.TaintEffectNoSchedule,
	})
	expiredSpare.Annotations = map[string]string{
		ReservedUntilAnnotation: now.Add(-1 * time.Minute).UTC().Format(time.RFC3339),
		ReservedAtAnnotation:    now.Add(-11 * time.Minute).UTC().Format(time.RFC3339),
	}

	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(suspectedNode, expiredSpare).Build()
	rec := &StandbyFailoverReconciler{
		Client:              fc,
		MatchNodeLabels:     DefaultFailoverMatchNodeLabels(),
		TopologyMatchLabels: DefaultFailoverTopologyLabels(),
		Now:                 func() time.Time { return now },
	}

	// Suspected-only node -> no allocation.
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: "gn-sus"}); err != nil {
		t.Fatal(err)
	}
	var gotSus corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "gn-sus"}, &gotSus); err != nil {
		t.Fatal(err)
	}
	if gotSus.Annotations[FailoverAllocatedAnnotation] != "" {
		t.Fatalf("suspected-only node must not allocate standby, got %q", gotSus.Annotations[FailoverAllocatedAnnotation])
	}

	// Expired reserved node -> returns to standby=true.
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: "gn-exp"}); err != nil {
		t.Fatal(err)
	}
	var gotExp corev1.Node
	if err := fc.Get(context.Background(), client.ObjectKey{Name: "gn-exp"}, &gotExp); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotExp, DefaultReservedTaintKey) || !HasTaint(&gotExp, DefaultStandbyTaintKey) {
		t.Fatalf("expected expired node returned to standby taint, got %+v", gotExp.Spec.Taints)
	}
	if gotExp.Annotations[ReservedUntilAnnotation] != "" {
		t.Fatal("expected reserved-until cleared on expiry")
	}
}

func TestFailoverPodTransformCompactnessAndDiagnosticPreservation(t *testing.T) {
	transform := NewFailoverPodTransform("nodehealth-system", DefaultFailoverStableOwnerLabelKeys(), DefaultFailoverTargetResources())

	// Diagnostic pod preserves full compact diagnostic status.
	diagPod := &corev1.Pod{
		Namespace: "nodehealth-system",
		Name:      "diag-1",
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			"job-name":     "failover-diag-job",
		},
		Spec: corev1.PodSpec{NodeName: "gn-1"},
		Status: corev1.PodStatus{
			Phase:  corev1.PodFailed,
			Reason: "OOMKilled",
		},
	}
	outDiagAny, err := transform(diagPod)
	if err != nil {
		t.Fatal(err)
	}
	outDiag := outDiagAny.(*corev1.Pod)
	if outDiag.Labels["job-name"] != "failover-diag-job" || outDiag.Status.Reason != "OOMKilled" {
		t.Fatalf("diagnostic pod fields unexpectedly stripped: %+v", outDiag)
	}

	// Workload pod strips heavy metadata/env/volumes/unrelated labels while keeping failover identity & GPU units.
	ctrlTrue := true
	wkPod := gpuPod("ml", "train-1-0", "gn-1", "uid-w1", 8, map[string]string{
		DefaultTrainTaskLabelKey: "train-1",
		"unrelated-noisy-label":  "strip-this",
	}, &metav1.OwnerReference{Kind: testFailoverJob, Name: "j1", UID: "j-uid", Controller: &ctrlTrue})
	wkPod.Annotations = map[string]string{"huge-annotation": "strip-this-too"}
	wkPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "SECRET_ENV", Value: "strip-env"}}

	wantID := DeriveFailoverID(wkPod, nil)
	outWkAny, err := transform(wkPod)
	if err != nil {
		t.Fatal(err)
	}
	outWk := outWkAny.(*corev1.Pod)
	if outWk.Annotations != nil || outWk.Labels["unrelated-noisy-label"] != "" {
		t.Fatalf("expected noisy annotations/labels stripped, got ann=%v labels=%v", outWk.Annotations, outWk.Labels)
	}
	if len(outWk.Spec.Containers) != 1 || len(outWk.Spec.Containers[0].Env) != 0 {
		t.Fatalf("expected stripped compact container without env, got %+v", outWk.Spec.Containers)
	}
	if gotID := DeriveFailoverID(outWk, nil); gotID != wantID {
		t.Fatalf("transformed pod derived ID %q != original %q", gotID, wantID)
	}
	if gotUnits := PodTargetResourceUnits(outWk, DefaultFailoverTargetResources()); gotUnits != 8 {
		t.Fatalf("transformed pod GPU units = %d, want 8", gotUnits)
	}
}

func TestFailoverTemplateHandlerJobSetAndJob(t *testing.T) {
	const testNS = "ml-team"
	handler := &FailoverTemplateHandler{Defaulter: &FailoverPodDefaulter{}}
	jobSetGVK := metav1.GroupVersionKind{Group: jobSetAPIGroup, Version: jobSetAPIVersion, Kind: jobSetKind}
	jobGVK := metav1.GroupVersionKind{Group: batchv1.GroupName, Version: "v1", Kind: jobKind}

	// 1) TrainTask JobSet with a GPU worker role and a CPU-only coordinator role.
	wantTrainID := DeriveFailoverID(&corev1.Pod{
		Namespace: testNS,
		Labels:    map[string]string{DefaultTrainTaskLabelKey: testFailoverTask},
	}, nil)
	jsRaw := []byte(`{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind": "JobSet",
		"metadata": {"name": "failover-train-alpha-r1-2", "namespace": "ml-team"},
		"spec": {
			"replicatedJobs": [
				{
					"name": "worker",
					"template": {
						"spec": {
							"template": {
								"metadata": {"labels": {"training.scclabs.dev/task": "failover-train-alpha"}},
								"spec": {
									"containers": [{"name": "node", "resources": {"limits": {"nvidia.com/gpu": "8"}}}]
								}
							}
						}
					}
				},
				{
					"name": "coord",
					"template": {
						"spec": {
							"template": {
								"metadata": {"labels": {"training.scclabs.dev/task": "failover-train-alpha"}},
								"spec": {
									"containers": [{"name": "coord", "resources": {"limits": {"cpu": "1"}}}]
								}
							}
						}
					}
				}
			]
		}
	}`)
	resp := handler.Handle(context.Background(), admission.Request{
		Namespace: testNS,
		Kind:      jobSetGVK,
		Object:    runtime.RawExtension{Raw: jsRaw},
	})
	if !resp.Allowed {
		t.Fatalf("expected JobSet allowed, got %+v", resp.Result)
	}
	if len(resp.Patches) == 0 {
		t.Fatalf("expected JSON patches for GPU worker role in JobSet")
	}
	var foundWorkerTol, foundCoordPatch bool
	for _, p := range resp.Patches {
		if p.Path == "/spec/replicatedJobs/0/template/spec/template/spec/tolerations" {
			foundWorkerTol = true
			rawVal, _ := json.Marshal(p.Value)
			var tols []corev1.Toleration
			if err := json.Unmarshal(rawVal, &tols); err != nil {
				t.Fatalf("unmarshal tolerations patch: %v", err)
			}
			if len(tols) != 1 || tols[0].Key != DefaultReservedTaintKey || tols[0].Value != wantTrainID {
				t.Fatalf("unexpected injected tolerations = %+v, want value %q", tols, wantTrainID)
			}
		}
		if p.Path == "/spec/replicatedJobs/1/template/spec/template/spec/tolerations" {
			foundCoordPatch = true
		}
	}
	if !foundWorkerTol {
		t.Fatalf("missing toleration patch on worker replicatedJob, patches=%+v", resp.Patches)
	}
	if foundCoordPatch {
		t.Fatalf("CPU-only coordinator replicatedJob must not be mutated, patches=%+v", resp.Patches)
	}

	// 2) Standalone JobSet without training.scclabs.dev/task uses jobset.sigs.k8s.io/jobset-name,
	// matching the exact ID derived for child Pods.
	wantStandaloneID := DeriveFailoverID(&corev1.Pod{
		Namespace: testNS,
		Labels:    map[string]string{DefaultJobSetNameLabelKey: "raw-js"},
	}, nil)
	rawJS := []byte(`{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind": "JobSet",
		"metadata": {"name": "raw-js", "namespace": "ml-team"},
		"spec": {
			"replicatedJobs": [{
				"name": "w",
				"template": {"spec": {"template": {"spec": {
					"tolerations": [{"key": "existing", "operator": "Exists"}],
					"containers": [{"name": "c", "resources": {"requests": {"nvidia.com/gpu": "1"}}}]
				}}}}
			}]
		}
	}`)
	rawResp := handler.Handle(context.Background(), admission.Request{
		Namespace: testNS,
		Kind:      jobSetGVK,
		Object:    runtime.RawExtension{Raw: rawJS},
	})
	if !rawResp.Allowed || len(rawResp.Patches) != 1 {
		t.Fatalf("expected 1 append patch for standalone JobSet, allowed=%v patches=%+v", rawResp.Allowed, rawResp.Patches)
	}
	tolJSON, _ := json.Marshal(rawResp.Patches[0].Value)
	var appended corev1.Toleration
	if err := json.Unmarshal(tolJSON, &appended); err != nil {
		t.Fatalf("unmarshal appended toleration: %v", err)
	}
	if appended.Key != DefaultReservedTaintKey || appended.Value != wantStandaloneID {
		t.Fatalf("standalone JobSet toleration = %+v, want %q", appended, wantStandaloneID)
	}

	// 3) batch/v1 Job with stable label gets injected; standalone Job without stable label is skipped (Pod webhook handles it).
	labeledJob := []byte(`{
		"apiVersion": "batch/v1",
		"kind": "Job",
		"metadata": {"name": "kubeflow-j1", "namespace": "ml-team"},
		"spec": {"template": {
			"metadata": {"labels": {"training.kubeflow.org/job-name": "kf-train-1"}},
			"spec": {"containers": [{"name": "c", "resources": {"limits": {"nvidia.com/gpu": "2"}}}]}
		}}
	}`)
	jobResp := handler.Handle(context.Background(), admission.Request{
		Namespace: testNS,
		Kind:      jobGVK,
		Object:    runtime.RawExtension{Raw: labeledJob},
	})
	if !jobResp.Allowed || len(jobResp.Patches) == 0 {
		t.Fatalf("expected patch on labeled batch/v1 Job, got allowed=%v patches=%+v", jobResp.Allowed, jobResp.Patches)
	}

	unlabeledJob := []byte(`{
		"apiVersion": "batch/v1",
		"kind": "Job",
		"metadata": {"name": "bare-j1", "namespace": "ml-team"},
		"spec": {"template": {"spec": {"containers": [{"name": "c", "resources": {"limits": {"nvidia.com/gpu": "1"}}}]}}}
	}`)
	unlabeledResp := handler.Handle(context.Background(), admission.Request{
		Namespace: testNS,
		Kind:      jobGVK,
		Object:    runtime.RawExtension{Raw: unlabeledJob},
	})
	if !unlabeledResp.Allowed || len(unlabeledResp.Patches) != 0 {
		t.Fatalf("expected no patch on unlabeled batch/v1 Job, got allowed=%v patches=%+v", unlabeledResp.Allowed, unlabeledResp.Patches)
	}

	// 4) Diagnostic Job managed by nodehealth must be skipped.
	diagJob := []byte(`{
		"apiVersion": "batch/v1",
		"kind": "Job",
		"metadata": {"name": "nh-verify-1", "namespace": "ml-team"},
		"spec": {"template": {
			"metadata": {"labels": {"nodehealth.scclabs.dev/managed-by": "nodehealth-controller", "training.scclabs.dev/task": "x"}},
			"spec": {"containers": [{"name": "c", "resources": {"limits": {"nvidia.com/gpu": "1"}}}]}
		}}
	}`)
	diagResp := handler.Handle(context.Background(), admission.Request{
		Namespace: testNS,
		Kind:      jobGVK,
		Object:    runtime.RawExtension{Raw: diagJob},
	})
	if !diagResp.Allowed || len(diagResp.Patches) != 0 {
		t.Fatalf("diagnostic Job must never be mutated, got patches=%+v", diagResp.Patches)
	}
}

func TestReportEscalationFailoverVictimGating(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 10, 6, 42, 0, time.UTC)

	t.Run("disabled skips failover-victim on L2 immediate and L3 escalation", func(t *testing.T) {
		nodeL2 := makeReadyNode("g0007-l2", "zone-a")
		nodeL3 := makeReadyNode("g0007-l3", "zone-a", corev1.Taint{
			Key:    DefaultSuspectedTaintKey,
			Value:  TaintValueTrue,
			Effect: corev1.TaintEffectNoSchedule,
		})
		const reportSource = "drill-platform"
		repL2 := &nhv1alpha1.NodeReport{
			Name:        "rep-l2-confirmed",
			Annotations: map[string]string{FailoverVictimAnnotation: "preexisting012345"},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: nodeL2.Name,
				Severity: nhv1alpha1.SeverityConfirmed,
				Action:   nhv1alpha1.ActionReport,
				Source:   reportSource,
				TaskRef:  "ml-prod/train-job-a",
				Reason:   testNCCLReason,
			},
		}
		repL3 := &nhv1alpha1.NodeReport{
			Name:        "rep-l3-suspected",
			Annotations: map[string]string{FailoverVictimAnnotation: "preexisting6789ab"},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: nodeL3.Name,
				Severity: nhv1alpha1.SeveritySuspected,
				Action:   nhv1alpha1.ActionReport,
				Source:   reportSource,
				TaskRef:  "ml-prod/train-job-b",
				Reason:   testNCCLReason,
			},
		}

		fc := fake.NewClientBuilder().WithScheme(s).
			WithStatusSubresource(&nhv1alpha1.NodeReport{}).
			WithObjects(nodeL2, nodeL3, repL2, repL3).
			Build()
		store := NewStaticPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 100, MinAllowed: 1},
		})
		rec := &NodeReportReconciler{
			Client:         fc,
			Scheme:         s,
			Policies:       store,
			EnableFailover: false,
			VictimTracker:  nil,
			Now:            func() time.Time { return now },
		}

		// L2 immediate escalation via Reconcile.
		if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: repL2.Name}); err != nil {
			t.Fatalf("reconcile L2 confirmed report: %v", err)
		}
		var gotL2 corev1.Node
		if err := fc.Get(context.Background(), client.ObjectKey{Name: nodeL2.Name}, &gotL2); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotL2, DefaultUnhealthyTaintKey) {
			t.Fatalf("expected unhealthy taint on %s, got %+v", nodeL2.Name, gotL2.Spec.Taints)
		}
		if got := gotL2.Annotations[FailoverVictimAnnotation]; got != "" {
			t.Fatalf("expected no failover-victim annotation when failover disabled, got %q", got)
		}

		// L3 escalation path (resolveReportVictimID + escalateNodeWithVictim, even if caller passes a victimID).
		if got := rec.resolveReportVictimID(repL3, nodeL3, now); got != "" {
			t.Fatalf("expected empty resolved victim ID when failover disabled, got %q", got)
		}
		if err := rec.escalateNodeWithVictim(context.Background(), nodeL3, testNCCLReason, "L3/nodereport/"+repL3.Name, "forced-victim-id", now); err != nil {
			t.Fatalf("escalateNodeWithVictim: %v", err)
		}
		var gotL3 corev1.Node
		if err := fc.Get(context.Background(), client.ObjectKey{Name: nodeL3.Name}, &gotL3); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotL3, DefaultUnhealthyTaintKey) || HasTaint(&gotL3, DefaultSuspectedTaintKey) {
			t.Fatalf("expected unhealthy taint and suspected taint removed on %s, got %+v", nodeL3.Name, gotL3.Spec.Taints)
		}
		if got := gotL3.Annotations[FailoverVictimAnnotation]; got != "" {
			t.Fatalf("expected no failover-victim annotation on L3 escalation when failover disabled, got %q", got)
		}
	})

	t.Run("enabled falls back to taskRef derivation without VictimTracker", func(t *testing.T) {
		node := makeReadyNode("g0007-enabled", "zone-a")
		rep := &nhv1alpha1.NodeReport{
			Name: "rep-enabled",
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: node.Name,
				Severity: nhv1alpha1.SeveritySuspected,
				Action:   nhv1alpha1.ActionReport,
				Source:   "drill-platform",
				TaskRef:  "ml-prod/train-job-c",
				Reason:   testNCCLReason,
			},
		}
		fc := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).Build()
		rec := &NodeReportReconciler{
			Client:         fc,
			Scheme:         s,
			EnableFailover: true,
			VictimTracker:  nil,
			Now:            func() time.Time { return now },
		}

		wantVictim := DeriveFailoverIDFromTaskRef(rep.Spec.TaskRef, nil)
		gotVictim := rec.resolveReportVictimID(rep, node, now)
		if gotVictim != wantVictim || gotVictim == "" {
			t.Fatalf("expected derived victim ID %q when failover enabled, got %q", wantVictim, gotVictim)
		}
		if err := rec.escalateNodeWithVictim(context.Background(), node, testNCCLReason, "L3/nodereport/"+rep.Name, gotVictim, now); err != nil {
			t.Fatalf("escalateNodeWithVictim: %v", err)
		}
		var gotNode corev1.Node
		if err := fc.Get(context.Background(), client.ObjectKey{Name: node.Name}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if gotNode.Annotations[FailoverVictimAnnotation] != wantVictim {
			t.Fatalf("expected failover-victim=%q, got %q", wantVictim, gotNode.Annotations[FailoverVictimAnnotation])
		}
	})
}

func TestEventBridgeSkipsFailoverVictimWhenFailoverDisabled(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 23, 10, 15, 0, 0, time.UTC)

	gpuNode := makeReadyNode("g0007-eb", "zone-a")
	ev := &eventsv1.Event{
		Namespace:           v5TestNSMLProd,
		Name:                "eb-jobset-fault",
		UID:                 types.UID("uid-eb-disabled-1"),
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              SuspectedNodeFaultEventReason,
		ReportingController: "jobset-controller",
		Regarding: corev1.ObjectReference{
			APIVersion: "jobset.x-k8s.io/v1alpha1",
			Kind:       jobSetKind,
			Namespace:  v5TestNSMLProd,
			Name:       "eb-disabled-train",
		},
		Related: &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       kindNode,
			Name:       gpuNode.Name,
		},
		Note: "node=g0007-eb source=jobset reason=NCCLTimeout: timeout",
	}

	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(gpuNode, ev).Build()
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget:           QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		MinDistinctTasks: 2,
	})
	rec := &EventBridgeReconciler{
		Client:            fc,
		Policies:          store,
		AllowedNamespaces: []string{v5TestNSMLProd},
		EnableFailover:    false,
		VictimTracker:     nil,
		Now:               func() time.Time { return now },
	}

	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Namespace: ev.Namespace, Name: ev.Name}); err != nil {
		t.Fatalf("reconcile event: %v", err)
	}
	var reps nhv1alpha1.NodeReportList
	if err := fc.List(context.Background(), &reps); err != nil {
		t.Fatal(err)
	}
	if len(reps.Items) != 1 {
		t.Fatalf("expected 1 bridged NodeReport, got %d", len(reps.Items))
	}
	if got := reps.Items[0].Annotations[FailoverVictimAnnotation]; got != "" {
		t.Fatalf("expected no failover-victim annotation on bridged NodeReport when failover disabled, got %q", got)
	}
}

func TestClearQuarantineAnnotationsRemovesFailoverPriority(t *testing.T) {
	node := &corev1.Node{
		Name: "g0007-clear",
		Annotations: map[string]string{
			QuarantineReasonAnnotation:       testNCCLReason,
			FailoverVictimAnnotation:         "clearvictim012345",
			FailoverVictimPriorityAnnotation: "1000",
			FailoverAllocatedAnnotation:      "tok:spare-1",
			"unrelated.io/keep":              "preserved",
		},
	}
	if !ClearQuarantineAnnotations(node) {
		t.Fatal("expected ClearQuarantineAnnotations to report changes")
	}
	for _, key := range []string{
		QuarantineReasonAnnotation,
		FailoverVictimAnnotation,
		FailoverVictimPriorityAnnotation,
		FailoverAllocatedAnnotation,
	} {
		if _, exists := node.Annotations[key]; exists {
			t.Fatalf("expected annotation %q to be deleted", key)
		}
	}
	if node.Annotations["unrelated.io/keep"] != "preserved" {
		t.Fatalf("expected unrelated annotation preserved, got %+v", node.Annotations)
	}
}
