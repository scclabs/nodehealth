//go:build contract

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

package contract

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

type capturingNotifier struct {
	mu     sync.Mutex
	events []notify.EventPayload
}

func (n *capturingNotifier) Notify(payload notify.EventPayload) {
	n.mu.Lock()
	n.events = append(n.events, payload)
	n.mu.Unlock()
}

func (n *capturingNotifier) has(event, node string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, ev := range n.events {
		if ev.Event == event && ev.Node == node {
			return true
		}
	}
	return false
}

// TestNodeHealthPolicyAutoClearChangeRequeuesExistingNodes verifies issue #14:
// a recovered Node that still carries the unhealthy taint must be reconciled
// as soon as a NodeHealthPolicy update enables autoClearHealthy, without
// waiting for another Node event, and emit NodeRecovered.
func TestNodeHealthPolicyAutoClearChangeRequeuesExistingNodes(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		diagNS   = "nodehealth-it-policy-change"
		suite    = "policy-requeue"
		nodeName = "it-policy-requeue-node-1"
		polName  = "it-policy-requeue"
	)

	capNotifier := &capturingNotifier{}
	logFn := func(context.Context, string, string, string) (string, error) { return "", nil }

	h := startE2EManager(t, diagNS, suite, logFn, capNotifier, nil, 0, time.Minute)
	defer h.stop(t)

	c := ctx(t)

	pol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: polName},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            1000,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"e2e-suite": suite}},
			UnhealthyConditions: []string{"GPUXidError=True"},
			AutoClearHealthy:    new(false),
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(1)),
			},
		},
	}
	if err := k8sClient.Create(c, pol); err != nil {
		t.Fatalf("create policy: %v", err)
	}
	t.Cleanup(func() {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: polName}, &cur); err == nil {
			_ = k8sClient.Delete(context.Background(), &cur)
		}
	})

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nodeName,
			Labels: map[string]string{"e2e-suite": suite, nodehealth.HostnameLabel: nodeName},
		},
	}
	if err := k8sClient.Create(c, node); err != nil {
		t.Fatalf("create node: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), node) })

	waitUntil(t, 10*time.Second, "policy Ready with 1 pool node", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(c, types.NamespacedName{Name: polName}, &cur); err != nil {
			return false
		}
		return cur.Status.PoolNodes == 1 && cur.Status.Conditions != nil
	})

	// Inject unhealthy condition -> node gets quarantined with the unhealthy taint.
	var n corev1.Node
	if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatal(err)
	}
	n.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		{Type: "GPUXidError", Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
	}
	if err := k8sClient.Status().Update(c, &n); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "node tainted after unhealthy condition", func() bool {
		var cur corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})

	// Condition recovers while autoClearHealthy is false: taint must remain.
	if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatal(err)
	}
	n.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		{Type: "GPUXidError", Status: corev1.ConditionFalse, LastTransitionTime: metav1.Now()},
	}
	if err := k8sClient.Status().Update(c, &n); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatal(err)
	}
	if !nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("taint cleared before policy enabled autoClearHealthy; test precondition broken")
	}

	// Flip autoClearHealthy to true. No further Node event occurs; the policy
	// watch must requeue the existing node and clear the taint.
	if err := k8sClient.Get(c, types.NamespacedName{Name: polName}, pol); err != nil {
		t.Fatal(err)
	}
	pol.Spec.AutoClearHealthy = new(true)
	if err := k8sClient.Update(c, pol); err != nil {
		t.Fatalf("update policy autoClearHealthy=true: %v", err)
	}

	waitUntil(t, 10*time.Second, "taint cleared and NodeRecovered emitted after policy change", func() bool {
		var cur corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			capNotifier.has(notify.EventNodeRecovered, nodeName)
	})
}
