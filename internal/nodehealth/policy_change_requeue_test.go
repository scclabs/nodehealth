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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func requestedNodeNames(reqs []reconcile.Request) []string {
	names := make([]string, 0, len(reqs))
	for _, r := range reqs {
		names = append(names, r.Name)
	}
	slices.Sort(names)
	return names
}

const testPoolB = "pool-b"

func makePoolNode(name, pool string) *corev1.Node {
	n := makeNode(name)
	n.Labels = map[string]string{testPoolKey: pool}
	EnsureTaint(n, DefaultUnhealthyTaintKey, TaintValueTrue)
	return n
}

func requeueTestPolicy(name, pool string, gen int64, autoClear bool) *nhv1alpha1.NodeHealthPolicy {
	return &nhv1alpha1.NodeHealthPolicy{
		Name: name, Generation: gen,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            100,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: pool}},
			UnhealthyConditions: []string{testXidCond},
			AutoClearHealthy:    new(autoClear),
		},
	}
}

func TestPolicyChangeRequeuesAffectedRecoveredNodes(t *testing.T) {
	s := testScheme(t)
	h100Tainted := makePoolNode(testNodeH1001, testPoolH100)
	a100Tainted := makePoolNode("a100-1", testPoolA100)
	pendingPolicy := requeueTestPolicy(testPoolH100Name, testPoolH100, 1, false)
	pol2 := requeueTestPolicy(testPoolH100Name, testPoolH100, 2, true)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(h100Tainted, a100Tainted, pol2).Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: mustRules(t, testXidCond+"=True"),
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	if err := store.UpsertPolicy(pendingPolicy); err != nil {
		t.Fatal(err)
	}
	store.UpdateNode(h100Tainted)
	store.UpdateNode(a100Tainted)

	rec := &NodeConditionReconciler{Client: c, Policies: store}
	reqs := rec.mapPolicyToNodeRequests(context.Background(), pol2)
	got := requestedNodeNames(reqs)
	if len(got) != 1 || got[0] != testNodeH1001 {
		t.Fatalf("expected only %s requeued, got %v", testNodeH1001, got)
	}
	if !store.HasPolicy(testPoolH100Name) {
		t.Fatal("expected map function to compile latest policy into store")
	}

	// Reconciling the requeued node clears the taint now that autoClearHealthy is true.
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: testNodeH1001}); err != nil {
		t.Fatal(err)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNodeH1001}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected taint cleared on %s after policy autoClearHealthy enabled", testNodeH1001)
	}
}

func TestPolicyChangeRequeueRespectsShard(t *testing.T) {
	s := testScheme(t)
	pol := requeueTestPolicy(testPoolH100Name, testPoolH100, 1, true)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(pol).Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: mustRules(t, testXidCond+"=True"),
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	var owned, foreign *corev1.Node
	for i := 0; i < 50 && (owned == nil || foreign == nil); i++ {
		name := "shard-node-" + string(rune('a'+i))
		n := makePoolNode(name, testPoolH100)
		switch {
		case owned == nil && ShardConfig{ID: 0, Count: 2}.OwnsNode(name):
			owned = n
		case foreign == nil && !(ShardConfig{ID: 0, Count: 2}.OwnsNode(name)):
			foreign = n
		}
	}
	store.UpdateNode(owned)
	store.UpdateNode(foreign)

	rec := &NodeConditionReconciler{Client: c, Policies: store, Shard: ShardConfig{ID: 0, Count: 2}}
	reqs := rec.mapPolicyToNodeRequests(context.Background(), pol)
	if len(reqs) != 1 || reqs[0].Name != owned.Name {
		t.Fatalf("expected only shard-owned %s requeued, got %v", owned.Name, requestsToStrings(reqs))
	}
}

func requestsToStrings(reqs []reconcile.Request) []string {
	out := make([]string, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, r.Name)
	}
	return out
}

func newTestNodeIndexer(t *testing.T, nodes ...*corev1.Node) toolscache.Store {
	t.Helper()
	indexer := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
	for _, n := range nodes {
		if err := indexer.Add(n); err != nil {
			t.Fatal(err)
		}
	}
	return indexer
}

func mustRules(t *testing.T, raw ...string) []ConditionRule {
	t.Helper()
	rules, err := ParseConditionRules(raw)
	if err != nil {
		t.Fatal(err)
	}
	return rules
}

func TestPolicyChangeRequeueOnSelectorChangeViaNodeStore(t *testing.T) {
	s := testScheme(t)
	oldSel := requeueTestPolicy("sel-pol", testPoolA100, 1, true)
	newSel := requeueTestPolicy("sel-pol", testPoolB, 2, true)
	newSel.Spec.NodeSelector = &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolB}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(newSel).Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: mustRules(t, testXidCond+"=True"),
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	if err := store.UpsertPolicy(oldSel); err != nil {
		t.Fatal(err)
	}
	poolA := makePoolNode("pool-a-node", testPoolA100)
	store.UpdateNode(poolA)

	// pool-b node is only present in the cached Node store (not yet matched by any policy tracker).
	poolB := makePoolNode("pool-b-node", testPoolB)
	indexer := newTestNodeIndexer(t, poolA, poolB)
	store.SetNodeStore(indexer)

	// Simulate PolicyStore's informer handler already ingesting the new policy
	// before the controller map function runs, as can happen concurrently.
	if err := store.UpsertPolicy(newSel); err != nil {
		t.Fatal(err)
	}

	rec := &NodeConditionReconciler{Client: c, Policies: store}
	// Update events invoke the map function for both the old and new object.
	seen := map[string]struct{}{}
	for _, evtPol := range []*nhv1alpha1.NodeHealthPolicy{oldSel, newSel} {
		for _, name := range requestedNodeNames(rec.mapPolicyToNodeRequests(context.Background(), evtPol)) {
			seen[name] = struct{}{}
		}
	}
	got := make([]string, 0, len(seen))
	for name := range seen {
		got = append(got, name)
	}
	slices.Sort(got)
	if len(got) != 2 || got[0] != "pool-a-node" || got[1] != "pool-b-node" {
		t.Fatalf("expected old and new selector pool nodes requeued, got %v", got)
	}
}

func TestPolicyChangeRequeueOnDelete(t *testing.T) {
	s := testScheme(t)
	pol := requeueTestPolicy(testPoolH100Name, testPoolH100, 1, true)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects().Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: mustRules(t, testXidCond+"=True"),
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}
	n := makePoolNode(testNodeH1001, testPoolH100)
	store.UpdateNode(n)

	rec := &NodeConditionReconciler{Client: c, Policies: store}
	got := requestedNodeNames(rec.mapPolicyToNodeRequests(context.Background(), pol))
	if len(got) != 1 || got[0] != testNodeH1001 {
		t.Fatalf("expected %s requeued on policy delete, got %v", testNodeH1001, got)
	}
	if store.HasPolicy(testPoolH100Name) {
		t.Fatal("expected deleted policy removed from store")
	}
}

func TestPolicyEventPredicateIgnoresStatusOnlyUpdates(t *testing.T) {
	pred := (&NodeConditionReconciler{}).PolicyEventPredicate()
	oldPol := requeueTestPolicy(testPoolH100Name, testPoolH100, 1, false)
	sameGen := oldPol.DeepCopy()
	sameGen.Status.PoolNodes = 4
	if pred.Update(event.UpdateEvent{ObjectOld: oldPol, ObjectNew: sameGen}) {
		t.Fatal("expected status-only policy update (same generation) to be ignored")
	}
	newGen := requeueTestPolicy(testPoolH100Name, testPoolH100, 2, true)
	if !pred.Update(event.UpdateEvent{ObjectOld: oldPol, ObjectNew: newGen}) {
		t.Fatal("expected spec policy update (generation bump) to be admitted")
	}
	if !pred.Create(event.CreateEvent{Object: oldPol}) {
		t.Fatal("expected policy create admitted")
	}
	if !pred.Delete(event.DeleteEvent{Object: oldPol}) {
		t.Fatal("expected policy delete admitted")
	}
}
