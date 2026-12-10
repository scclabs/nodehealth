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
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func makeTaintedNode(name string, taintKeys ...string) *corev1.Node {
	n := makeNode(name)
	for _, k := range taintKeys {
		n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{
			Key:    k,
			Value:  TaintValueTrue,
			Effect: corev1.TaintEffectNoSchedule,
		})
	}
	return n
}

func makePodOnNode(ns, name, nodeName string) *corev1.Pod {
	return &corev1.Pod{
		Namespace: ns,
		Name:      name,
		Spec: corev1.PodSpec{
			NodeName: nodeName,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}
}

type evictionRecorder struct {
	mu          sync.Mutex
	evicted     []types.NamespacedName
	deleteCalls []types.NamespacedName
	blockPDB    map[types.NamespacedName]bool
	deleteOnEv  bool
}

func (e *evictionRecorder) funcs() interceptor.Funcs {
	return interceptor.Funcs{
		SubResourceCreate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, subResource client.Object, opts ...client.SubResourceCreateOption) error {
			if subResourceName != "eviction" {
				return c.SubResource(subResourceName).Create(ctx, obj, subResource, opts...)
			}
			ev, ok := subResource.(*policyv1.Eviction)
			if !ok {
				return apierrors.NewBadRequest("expected policy/v1 Eviction")
			}
			key := types.NamespacedName{Namespace: ev.Namespace, Name: ev.Name}
			e.mu.Lock()
			blocked := e.blockPDB[key]
			deleteOnEv := e.deleteOnEv
			if !blocked {
				e.evicted = append(e.evicted, key)
			}
			e.mu.Unlock()
			if blocked {
				return apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget", 1)
			}
			if deleteOnEv {
				return c.Delete(ctx, obj)
			}
			return nil
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if pod, ok := obj.(*corev1.Pod); ok {
				e.mu.Lock()
				e.deleteCalls = append(e.deleteCalls, types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name})
				e.mu.Unlock()
			}
			return c.Delete(ctx, obj, opts...)
		},
	}
}

func (e *evictionRecorder) evictedNames() []types.NamespacedName {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]types.NamespacedName, len(e.evicted))
	copy(out, e.evicted)
	return out
}

func (e *evictionRecorder) deletedPods() []types.NamespacedName {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]types.NamespacedName, len(e.deleteCalls))
	copy(out, e.deleteCalls)
	return out
}

func TestDrainNeverDrainsSuspectedOnlyNode(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultSuspectedTaintKey)
	pod := makePodOnNode("default", "train-job-0", testNode1)

	rec := &evictionRecorder{}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, pod).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{Client: c}
	pred := r.EventPredicate()
	if pred.Create(event.CreateEvent{Object: node}) {
		t.Fatal("expected EventPredicate to ignore suspected-only node on Create")
	}

	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no requeue for suspected-only node, got %v", res.RequeueAfter)
	}
	if len(rec.evictedNames()) != 0 {
		t.Fatalf("suspected-only node must never be drained, got evictions: %+v", rec.evictedNames())
	}

	var got corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != "" {
		t.Fatalf("expected no drain-state annotation on suspected-only node, got %q", got.Annotations[DrainStateAnnotation])
	}
}

func TestDrainSkipsControlPlaneAndExemptNodes(t *testing.T) {
	s := testScheme(t)
	cpNode := makeTaintedNode("cp-1", DefaultUnhealthyTaintKey)
	cpNode.Labels = map[string]string{controlPlaneRoleLabel: ""}

	exemptNode := makeTaintedNode("exempt-1", DefaultUnhealthyTaintKey)
	exemptNode.Annotations = map[string]string{DrainExemptNodeAnnotation: annotationValueTrue}

	outOfPoolNode := makeTaintedNode(testCPUNode1, DefaultUnhealthyTaintKey)
	outOfPoolNode.Labels = map[string]string{testPoolKey: testPoolCPU}

	rec := &evictionRecorder{}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(
			cpNode, makePodOnNode("default", "p-cp", "cp-1"),
			exemptNode, makePodOnNode("default", "p-ex", "exempt-1"),
			outOfPoolNode, makePodOnNode("default", "p-cpu", testCPUNode1),
		).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{
		Client:       c,
		PoolSelector: labels.SelectorFromSet(labels.Set{testPoolKey: testPoolGPU}),
	}

	for _, name := range []string{"cp-1", "exempt-1", testCPUNode1} {
		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: name})
		if err != nil {
			t.Fatalf("unexpected error for %s: %v", name, err)
		}
		if res.RequeueAfter != 0 {
			t.Fatalf("expected no requeue for skipped node %s, got %v", name, res.RequeueAfter)
		}
		var got corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Annotations[DrainStateAnnotation] != "" {
			t.Fatalf("expected no drain-state on skipped node %s, got %q", name, got.Annotations[DrainStateAnnotation])
		}
	}

	if len(rec.evictedNames()) != 0 {
		t.Fatalf("expected 0 evictions on skipped nodes, got %+v", rec.evictedNames())
	}
}

func TestDrainSkipsProtectedPodsAndTransitionsToDrained(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)

	dsPod := makePodOnNode("default", "ds-pod", testNode1)
	dsPod.OwnerReferences = []metav1.OwnerReference{{Kind: testKindDaemonSet, Name: "gpu-exporter"}}

	mirrorPod := makePodOnNode("default", "kube-apiserver-mirror", testNode1)
	mirrorPod.Annotations = map[string]string{mirrorPodAnnotation: "hash-123"}

	kubeSysPod := makePodOnNode("kube-system", "coredns-0", testNode1)
	nhSysPod := makePodOnNode("nodehealth-system", "nodehealth-ctrl", testNode1)

	noDrainPod := makePodOnNode("default", "pinned-pod", testNode1)
	noDrainPod.Annotations = map[string]string{NoDrainPodAnnotation: annotationValueTrue}

	succeededPod := makePodOnNode("default", "done-pod", testNode1)
	succeededPod.Status.Phase = corev1.PodSucceeded

	failedPod := makePodOnNode("default", "failed-pod", testNode1)
	failedPod.Status.Phase = corev1.PodFailed

	otherNodePod := makePodOnNode("default", "other-node-pod", testNode2)

	rec := &evictionRecorder{}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, dsPod, mirrorPod, kubeSysPod, nhSysPod, noDrainPod, succeededPod, failedPod, otherNodePod).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	var callbackNode, callbackResult string
	r := &NodeDrainReconciler{
		Client: c,
		OnDrained: func(n, result, _ string) {
			callbackNode = n
			callbackResult = result
		},
	}

	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected immediate completion when only skipped pods remain, got requeue %v", res.RequeueAfter)
	}
	if len(rec.evictedNames()) != 0 {
		t.Fatalf("expected 0 evictions for skipped pods, got %+v", rec.evictedNames())
	}

	var got corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != DrainStateDrained {
		t.Fatalf("expected drain-state=%s, got %q", DrainStateDrained, got.Annotations[DrainStateAnnotation])
	}
	if callbackNode != testNode1 || callbackResult != drainResultSucceeded {
		t.Fatalf("unexpected OnDrained callback: node=%q result=%q", callbackNode, callbackResult)
	}
}

func TestDrainEvictsWorkloadPodsAndCompletes(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	pod1 := makePodOnNode("ml", "train-0", testNode1)
	pod2 := makePodOnNode("ml", "infer-0", testNode1)

	rec := &evictionRecorder{deleteOnEv: true}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, pod1, pod2).
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, func(obj client.Object) []string {
			p := obj.(*corev1.Pod)
			if p.Spec.NodeName == "" {
				return nil
			}
			return []string{p.Spec.NodeName}
		}).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	now := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	var callbackResult string
	r := &NodeDrainReconciler{
		Client:          c,
		UsePodNodeIndex: true,
		Now:             func() time.Time { return now },
		OnDrained: func(_, result, _ string) {
			callbackResult = result
		},
	}

	// Pass 1: evicts both workload pods and requeues to confirm termination.
	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("pass 1 error: %v", err)
	}
	if res.RequeueAfter != drainPollRequeue {
		t.Fatalf("expected requeue %v after evicting pods, got %v", drainPollRequeue, res.RequeueAfter)
	}
	if len(rec.evictedNames()) != 2 {
		t.Fatalf("expected 2 evictions, got %+v", rec.evictedNames())
	}

	var mid corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &mid); err != nil {
		t.Fatal(err)
	}
	if mid.Annotations[DrainStateAnnotation] != DrainStateDraining {
		t.Fatalf("expected Draining state after pass 1, got %q", mid.Annotations[DrainStateAnnotation])
	}
	if mid.Annotations[DrainStartedAtAnnotation] != now.Format(time.RFC3339) {
		t.Fatalf("expected drain-started-at=%s, got %q", now.Format(time.RFC3339), mid.Annotations[DrainStartedAtAnnotation])
	}

	// Pass 2: evicted pods are gone, node transitions to Drained.
	res, err = r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("pass 2 error: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no requeue after drain completes, got %v", res.RequeueAfter)
	}

	var done corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &done); err != nil {
		t.Fatal(err)
	}
	if done.Annotations[DrainStateAnnotation] != DrainStateDrained {
		t.Fatalf("expected Drained state after pass 2, got %q", done.Annotations[DrainStateAnnotation])
	}
	if callbackResult != drainResultSucceeded {
		t.Fatalf("expected OnDrained result %q, got %q", drainResultSucceeded, callbackResult)
	}
}

func TestDrainPDBBlockAndTimeoutWithoutForceDelete(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	pod := makePodOnNode("serving", "api-0", testNode1)

	rec := &evictionRecorder{
		blockPDB: map[types.NamespacedName]bool{
			{Namespace: "serving", Name: "api-0"}: true,
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, pod).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	now := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	var callbackResult string
	r := &NodeDrainReconciler{
		Client:       c,
		DrainTimeout: 10 * time.Minute,
		Now:          func() time.Time { return now },
		OnDrained: func(_, result, _ string) {
			callbackResult = result
		},
	}

	// Pass 1: blocked by PDB -> requeue after 15s, stays Draining.
	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("pass 1 error: %v", err)
	}
	if res.RequeueAfter != drainPDBRequeue {
		t.Fatalf("expected PDB requeue %v, got %v", drainPDBRequeue, res.RequeueAfter)
	}

	// Advance past DrainTimeout.
	now = now.Add(11 * time.Minute)
	res, err = r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("timeout pass error: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no requeue after timeout, got %v", res.RequeueAfter)
	}

	var got corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != DrainStateTimeout {
		t.Fatalf("expected drain-state=%s, got %q", DrainStateTimeout, got.Annotations[DrainStateAnnotation])
	}
	if callbackResult != drainResultTimeout {
		t.Fatalf("expected OnDrained result %q, got %q", drainResultTimeout, callbackResult)
	}
	if len(rec.deletedPods()) != 0 {
		t.Fatalf("timeout must NEVER force-delete pods, got deletes: %+v", rec.deletedPods())
	}

	// Verify the pod still exists.
	var stillThere corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "serving", Name: "api-0"}, &stillThere); err != nil {
		t.Fatalf("expected pod to remain after drain timeout: %v", err)
	}
}

func TestDrainClearingUnhealthyTaintClearsAnnotations(t *testing.T) {
	s := testScheme(t)
	node := makeNode(testNode1)
	node.Annotations = map[string]string{
		DrainStateAnnotation:     DrainStateDrained,
		DrainStartedAtAnnotation: "2026-04-01T10:00:00Z",
		"keep-me":                "yes",
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()
	r := &NodeDrainReconciler{Client: c}

	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected no requeue, got %v", res.RequeueAfter)
	}

	var got corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != "" || got.Annotations[DrainStartedAtAnnotation] != "" {
		t.Fatalf("expected drain annotations to be cleared, got %+v", got.Annotations)
	}
	if got.Annotations["keep-me"] != "yes" {
		t.Fatalf("expected unrelated annotations to be preserved, got %+v", got.Annotations)
	}
}

func TestDrainMaxConcurrentDrainsLimitsActiveNodes(t *testing.T) {
	s := testScheme(t)
	n1 := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	n2 := makeTaintedNode(testNode2, DefaultUnhealthyTaintKey)
	n3 := makeTaintedNode(testNode3, DefaultUnhealthyTaintKey)

	p1 := makePodOnNode("default", "w-1", testNode1)
	p2 := makePodOnNode("default", "w-2", testNode2)
	p3 := makePodOnNode("default", "w-3", testNode3)

	rec := &evictionRecorder{deleteOnEv: false}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(n1, n2, n3, p1, p2, p3).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{
		Client:              c,
		MaxConcurrentDrains: 2,
	}

	// Nodes 1 and 2 acquire both slots and start draining.
	for _, name := range []string{testNode1, testNode2} {
		res, err := r.Reconcile(context.Background(), ctrl.Request{Name: name})
		if err != nil {
			t.Fatalf("reconcile %s error: %v", name, err)
		}
		if res.RequeueAfter != drainPollRequeue {
			t.Fatalf("expected %s to enter active drain poll requeue %v, got %v", name, drainPollRequeue, res.RequeueAfter)
		}
	}

	// Node 3 must be deferred because both slots are occupied.
	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode3})
	if err != nil {
		t.Fatalf("reconcile gn-3 error: %v", err)
	}
	if res.RequeueAfter != drainSlotRequeue {
		t.Fatalf("expected gn-3 to be deferred by %v, got %v", drainSlotRequeue, res.RequeueAfter)
	}
	var got3 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode3}, &got3); err != nil {
		t.Fatal(err)
	}
	if got3.Annotations[DrainStateAnnotation] != "" {
		t.Fatalf("expected deferred gn-3 to have no drain-state annotation yet, got %q", got3.Annotations[DrainStateAnnotation])
	}

	// Delete gn-1's pod and finish draining gn-1 to release a slot.
	if err := c.Delete(context.Background(), p1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatalf("finish gn-1 error: %v", err)
	}

	// Now gn-3 can acquire the freed slot and start draining.
	res, err = r.Reconcile(context.Background(), ctrl.Request{Name: testNode3})
	if err != nil {
		t.Fatalf("reconcile gn-3 after slot release error: %v", err)
	}
	if res.RequeueAfter != drainPollRequeue {
		t.Fatalf("expected gn-3 to start draining with requeue %v, got %v", drainPollRequeue, res.RequeueAfter)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode3}, &got3); err != nil {
		t.Fatal(err)
	}
	if got3.Annotations[DrainStateAnnotation] != DrainStateDraining {
		t.Fatalf("expected gn-3 to be Draining after slot release, got %q", got3.Annotations[DrainStateAnnotation])
	}
}

func TestDrainTransformPodForDrainCache(t *testing.T) {
	delTime := metav1.NewTime(time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC))
	pod := &corev1.Pod{
		Name:              "train-0",
		Namespace:         "ml",
		Labels:            map[string]string{"app": "train"},
		DeletionTimestamp: &delTime,
		Annotations: map[string]string{
			NoDrainPodAnnotation:  annotationValueTrue,
			lastAppliedAnnotation: `{"huge":"json"}`,
		},
		OwnerReferences: []metav1.OwnerReference{
			{Kind: testKindDaemonSet, Name: "ds-1"},
		},
		ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		Spec: corev1.PodSpec{
			NodeName: testNode1,
			Containers: []corev1.Container{
				{Name: "main", Image: "pytorch:latest", Env: []corev1.EnvVar{{Name: "A", Value: "B"}}},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}

	out, err := TransformPodForDrainCache(pod)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	trimmed := out.(*corev1.Pod)

	if trimmed.Name != "train-0" || trimmed.Namespace != "ml" {
		t.Fatalf("lost Name/Namespace: %s/%s", trimmed.Namespace, trimmed.Name)
	}
	if trimmed.Spec.NodeName != testNode1 || len(trimmed.Spec.Containers) != 0 {
		t.Fatalf("unexpected trimmed Spec: %+v", trimmed.Spec)
	}
	if trimmed.Status.Phase != corev1.PodRunning || len(trimmed.Status.Conditions) != 0 {
		t.Fatalf("unexpected trimmed Status: %+v", trimmed.Status)
	}
	if trimmed.Annotations[NoDrainPodAnnotation] != annotationValueTrue || trimmed.Annotations[lastAppliedAnnotation] != "" {
		t.Fatalf("unexpected trimmed Annotations: %+v", trimmed.Annotations)
	}
	if len(trimmed.OwnerReferences) != 1 || trimmed.OwnerReferences[0].Kind != testKindDaemonSet {
		t.Fatalf("lost OwnerReferences: %+v", trimmed.OwnerReferences)
	}
	if trimmed.DeletionTimestamp == nil || !trimmed.DeletionTimestamp.Equal(&delTime) {
		t.Fatalf("lost DeletionTimestamp: %+v", trimmed.DeletionTimestamp)
	}
	if len(trimmed.ManagedFields) != 0 || len(trimmed.Labels) != 0 {
		t.Fatalf("expected ManagedFields and Labels to be stripped")
	}

	diagPod := &corev1.Pod{
		Name:      "diag-rep-1-abc",
		Namespace: defaultDiagNamespace,
		Labels: map[string]string{
			ManagedByLabel: ManagedByValue,
			"job-name":     "diag-rep-1",
			"extra":        "drop-me",
		},
		Spec:   corev1.PodSpec{NodeName: testNode1},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	diagOut, err := TransformPodForDrainCache(diagPod)
	if err != nil {
		t.Fatalf("TransformPodForDrainCache diag pod error: %v", err)
	}
	diagTrimmed := diagOut.(*corev1.Pod)
	if diagTrimmed.Labels[ManagedByLabel] != ManagedByValue || diagTrimmed.Labels["job-name"] != "diag-rep-1" || len(diagTrimmed.Labels) != 2 {
		t.Fatalf("expected diagnostic pod labels to be preserved, got %+v", diagTrimmed.Labels)
	}
}

func TestDrainWaitsForTerminatingEvictablePod(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	delTime := metav1.NewTime(time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC))
	terminatingPod := makePodOnNode("ml", "terminating-0", testNode1)
	terminatingPod.DeletionTimestamp = &delTime
	terminatingPod.Finalizers = []string{"test.scclabs.dev/hold"}

	rec := &evictionRecorder{}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, terminatingPod).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{Client: c}
	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter != drainPollRequeue {
		t.Fatalf("expected requeue %v while evictable pod is terminating, got %v", drainPollRequeue, res.RequeueAfter)
	}
	if len(rec.evictedNames()) != 0 {
		t.Fatalf("should not re-evict already terminating pod, got %+v", rec.evictedNames())
	}

	var got corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[DrainStateAnnotation] != DrainStateDraining {
		t.Fatalf("expected Draining while terminating pod remains, got %q", got.Annotations[DrainStateAnnotation])
	}
}
