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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/notify"
)

type sliceDrainNotifier struct {
	mu     sync.Mutex
	events []notify.EventPayload
}

func (n *sliceDrainNotifier) Notify(p notify.EventPayload) {
	n.mu.Lock()
	n.events = append(n.events, p)
	n.mu.Unlock()
}

func (n *sliceDrainNotifier) all() []notify.EventPayload {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]notify.EventPayload, len(n.events))
	copy(out, n.events)
	return out
}

func podNodeNameIndex(obj client.Object) []string {
	p, ok := obj.(*corev1.Pod)
	if !ok || p.Spec.NodeName == "" {
		return nil
	}
	return []string{p.Spec.NodeName}
}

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

func newDrainPolicyStore(sel labels.Selector) *PolicyStore {
	return NewStaticPolicyStore(ResolvedPolicy{
		DrainEnabled: true,
		Budget:       QuarantineBudget{PoolSelector: sel},
	})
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

	r := &NodeDrainReconciler{Client: c, Policies: newDrainPolicyStore(nil)}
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
	exemptNode.Annotations = map[string]string{ExemptAnnotation: annotationValueTrue}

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
		Client:   c,
		Policies: newDrainPolicyStore(labels.SelectorFromSet(labels.Set{testPoolKey: testPoolGPU})),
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
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	notifier := &sliceDrainNotifier{}
	r := &NodeDrainReconciler{
		Client:   c,
		Policies: newDrainPolicyStore(nil),
		Notifier: notifier,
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
	evs := notifier.all()
	if len(evs) != 1 || evs[0].Node != testNode1 || evs[0].Event != notify.EventNodeDrained {
		t.Fatalf("unexpected drain notifications: %+v", evs)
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
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	now := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	notifier := &sliceDrainNotifier{}
	r := &NodeDrainReconciler{
		Client:   c,
		Policies: newDrainPolicyStore(nil),
		Now:      func() time.Time { return now },
		Notifier: notifier,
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
	evs := notifier.all()
	if len(evs) != 1 || evs[0].Event != notify.EventNodeDrained {
		t.Fatalf("expected NodeDrained notification, got %+v", evs)
	}
}

func TestDrainPDBBlockAndTimeoutWithoutForceDelete(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	pod := makePodOnNode(testPoolServing, "api-0", testNode1)

	rec := &evictionRecorder{
		blockPDB: map[types.NamespacedName]bool{
			{Namespace: testPoolServing, Name: "api-0"}: true,
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node, pod).
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	now := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	notifier := &sliceDrainNotifier{}
	r := &NodeDrainReconciler{
		Client:       c,
		Policies:     newDrainPolicyStore(nil),
		DrainTimeout: 10 * time.Minute,
		Now:          func() time.Time { return now },
		Notifier:     notifier,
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
	evs := notifier.all()
	if len(evs) != 1 || evs[0].Event != notify.EventNodeDrainTimeout {
		t.Fatalf("expected NodeDrainTimeout notification, got %+v", evs)
	}
	if len(rec.deletedPods()) != 0 {
		t.Fatalf("timeout must NEVER force-delete pods, got deletes: %+v", rec.deletedPods())
	}

	// Verify the pod still exists.
	var stillThere corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testPoolServing, Name: "api-0"}, &stillThere); err != nil {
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
	r := &NodeDrainReconciler{Client: c, Policies: newDrainPolicyStore(nil)}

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
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{
		Client:              c,
		Policies:            newDrainPolicyStore(nil),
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
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{Client: c, Policies: newDrainPolicyStore(nil)}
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

func TestDrainEventPredicateBlocksSelfUpdateAndHealthyHeartbeats(t *testing.T) {
	r := &NodeDrainReconciler{Policies: newDrainPolicyStore(nil)}
	pred := r.EventPredicate()

	// Healthy node heartbeat without drain state must be filtered out.
	healthyOld := makeNode(testNode1)
	healthyNew := makeNode(testNode1)
	if pred.Update(event.UpdateEvent{ObjectOld: healthyOld, ObjectNew: healthyNew}) {
		t.Fatal("expected UpdateFunc to ignore healthy node heartbeat")
	}

	// Self-update transitioning Draining -> Drained must be blocked.
	drainingNode := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	drainingNode.Annotations = map[string]string{DrainStateAnnotation: DrainStateDraining}
	drainedNode := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	drainedNode.Annotations = map[string]string{DrainStateAnnotation: DrainStateDrained}
	if pred.Update(event.UpdateEvent{ObjectOld: drainingNode, ObjectNew: drainedNode}) {
		t.Fatal("expected UpdateFunc to block self-update to Drained")
	}

	// Self-update transitioning Draining -> Timeout must be blocked.
	timeoutNode := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
	timeoutNode.Annotations = map[string]string{DrainStateAnnotation: DrainStateTimeout}
	if pred.Update(event.UpdateEvent{ObjectOld: drainingNode, ObjectNew: timeoutNode}) {
		t.Fatal("expected UpdateFunc to block self-update to Timeout")
	}

	// Subsequent heartbeat while already Drained must remain blocked.
	drainedNode2 := drainedNode.DeepCopy()
	if pred.Update(event.UpdateEvent{ObjectOld: drainedNode, ObjectNew: drainedNode2}) {
		t.Fatal("expected UpdateFunc to ignore heartbeat on already-Drained node")
	}

	// Unhealthy taint added must pass through.
	if !pred.Update(event.UpdateEvent{ObjectOld: healthyOld, ObjectNew: makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)}) {
		t.Fatal("expected UpdateFunc to accept unhealthy taint addition")
	}
}

func TestDrainNotificationEmittedAtMostOnce(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)

	var conflictOnce sync.Mutex
	failNextDrainedPatch := true

	funcs := interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if n, ok := obj.(*corev1.Node); ok && n.Annotations[DrainStateAnnotation] == DrainStateDrained {
				conflictOnce.Lock()
				shouldFail := failNextDrainedPatch
				failNextDrainedPatch = false
				conflictOnce.Unlock()
				if shouldFail {
					return apierrors.NewConflict(schema.GroupResource{Resource: "nodes"}, n.Name, nil)
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node).
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(funcs).
		Build()

	notifier := &sliceDrainNotifier{}
	r := &NodeDrainReconciler{
		Client:   c,
		Policies: newDrainPolicyStore(nil),
		Notifier: notifier,
	}

	// First reconcile hits optimistic-lock Conflict on Drained patch -> must return error and NOT emit notification.
	_, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict error on first reconcile, got: %v", err)
	}
	if got := len(notifier.all()); got != 0 {
		t.Fatalf("expected 0 drain notifications on conflicted patch, got %d", got)
	}

	// Retry succeeds -> notification emitted exactly once.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatalf("second reconcile error: %v", err)
	}
	if got := len(notifier.all()); got != 1 {
		t.Fatalf("expected 1 drain notification after successful patch, got %d", got)
	}

	// Repeated reconciles after Drained must never emit notification again.
	for i := range 3 {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
			t.Fatalf("repeat reconcile %d error: %v", i, err)
		}
	}
	if got := len(notifier.all()); got != 1 {
		t.Fatalf("expected drain notification to be emitted at most once, got %d", got)
	}
}

func TestDrainRespectsPolicyStore(t *testing.T) {
	s := testScheme(t)

	defaults := ResolvedPolicy{
		DrainEnabled: true,
		Budget: QuarantineBudget{
			PoolSelector: labels.SelectorFromSet(labels.Set{testPoolKey: "gpu-default"}),
		},
	}
	store := NewPolicyStore(defaults, nil)
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name: "gpu-a-policy",
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{testPoolKey: "gpu-a"},
			},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatalf("UpsertPolicy error: %v", err)
	}

	matchedNode := makeTaintedNode("gpu-a-1", DefaultUnhealthyTaintKey)
	matchedNode.Labels = map[string]string{testPoolKey: "gpu-a"}

	unmatchedNode := makeTaintedNode("cpu-1", DefaultUnhealthyTaintKey)
	unmatchedNode.Labels = map[string]string{testPoolKey: testPoolCPU}

	rec := &evictionRecorder{deleteOnEv: true}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(
			matchedNode, makePodOnNode("ml", "train-a", "gpu-a-1"),
			unmatchedNode, makePodOnNode("default", "web-cpu", "cpu-1"),
		).
		WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	r := &NodeDrainReconciler{
		Client:   c,
		Policies: store,
	}

	// Node matching PolicyStore policy is drained.
	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: "gpu-a-1"})
	if err != nil {
		t.Fatalf("reconcile matched node error: %v", err)
	}
	if res.RequeueAfter != drainPollRequeue {
		t.Fatalf("expected matched node to start draining, got requeue %v", res.RequeueAfter)
	}

	// Node outside PolicyStore policies and default selector is skipped.
	res, err = r.Reconcile(context.Background(), ctrl.Request{Name: "cpu-1"})
	if err != nil {
		t.Fatalf("reconcile unmatched node error: %v", err)
	}
	if res.RequeueAfter != 0 {
		t.Fatalf("expected unmatched node to be skipped, got requeue %v", res.RequeueAfter)
	}

	evicted := rec.evictedNames()
	if len(evicted) != 1 || evicted[0].Name != "train-a" {
		t.Fatalf("expected only train-a to be evicted, got %+v", evicted)
	}
}

const testDrainPageToken = "tok-2"

type pagedPodReader struct {
	mu       sync.Mutex
	pages    map[string][]corev1.Pod
	listOpts []client.ListOptions
}

func (p *pagedPodReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "")
}

func (p *pagedPodReader) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var lo client.ListOptions
	for _, opt := range opts {
		opt.ApplyToList(&lo)
	}
	p.mu.Lock()
	p.listOpts = append(p.listOpts, lo)
	p.mu.Unlock()

	podList, ok := list.(*corev1.PodList)
	if !ok {
		return nil
	}
	switch lo.Continue {
	case "":
		podList.Items = append([]corev1.Pod(nil), p.pages["page1"]...)
		podList.Continue = testDrainPageToken
	case testDrainPageToken:
		podList.Items = append([]corev1.Pod(nil), p.pages["page2"]...)
		podList.Continue = ""
	}
	return nil
}

func TestDrainUsesPodReaderWithPagination(t *testing.T) {
	s := testScheme(t)
	node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)

	// Cached Client intentionally contains NO pods (0 cluster-wide Pod cache).
	rec := &evictionRecorder{}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(node).
		WithInterceptorFuncs(rec.funcs()).
		Build()

	pod1 := makePodOnNode("ml", "train-page1", testNode1)
	pod2 := makePodOnNode("ml", "train-page2", testNode1)
	reader := &pagedPodReader{
		pages: map[string][]corev1.Pod{
			"page1": {*pod1},
			"page2": {*pod2},
		},
	}

	r := &NodeDrainReconciler{
		Client:    c,
		PodReader: reader,
		Policies:  newDrainPolicyStore(nil),
	}

	res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter != drainPollRequeue {
		t.Fatalf("expected requeue %v after evicting pods, got %v", drainPollRequeue, res.RequeueAfter)
	}

	evicted := rec.evictedNames()
	if len(evicted) != 2 {
		t.Fatalf("expected 2 evictions across 2 pages from PodReader, got %+v", evicted)
	}

	reader.mu.Lock()
	calls := len(reader.listOpts)
	firstLimit := reader.listOpts[0].Limit
	firstField := reader.listOpts[0].FieldSelector
	secondContinue := reader.listOpts[1].Continue
	reader.mu.Unlock()

	if calls != 2 {
		t.Fatalf("expected 2 paginated List calls on PodReader, got %d", calls)
	}
	if firstLimit != drainPodListPageSize {
		t.Fatalf("expected page limit %d, got %d", drainPodListPageSize, firstLimit)
	}
	if firstField == nil || firstField.String() != PodNodeNameIndexField+"="+testNode1 {
		t.Fatalf("expected field selector %s=%s, got %v", PodNodeNameIndexField, testNode1, firstField)
	}
	if secondContinue != testDrainPageToken {
		t.Fatalf("expected second page to pass Continue=%s, got %q", testDrainPageToken, secondContinue)
	}
}
