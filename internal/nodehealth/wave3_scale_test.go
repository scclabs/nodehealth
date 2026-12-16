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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func makeRealisticGPULabels(pool string, gfdTS int64) map[string]string {
	lbls := map[string]string{
		testPoolKey:                       pool,
		HostnameLabel:                     "gpu-5090-01",
		"node-role.kubernetes.io/gpu":     annotationValueTrue,
		"nvidia.com/gfd.timestamp":        fmt.Sprintf("%d", gfdTS),
		"nvidia.com/gpu.product":          "NVIDIA-GeForce-RTX-5090",
		"nvidia.com/gpu.count":            "8",
		"nvidia.com/gpu.memory":           "32607",
		"nvidia.com/cuda.driver-version":  "570.124.06",
		"nvidia.com/cuda.runtime-version": "12.9",
	}
	for i := range 50 {
		lbls[fmt.Sprintf("feature.node.kubernetes.io/cpu-cpuid.FEAT_%02d", i)] = annotationValueTrue
	}
	return lbls
}

func TestWave3GFDTimestampStormAndUnwatchedConditionsIgnored(t *testing.T) {
	rules, err := ParseConditionRules([]string{testGPUUnhealthyRule, testRoCEUnhealthyRule})
	if err != nil {
		t.Fatal(err)
	}
	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	})
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "rtx-5090",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			UnhealthyConditions: []string{testGPUUnhealthyRule, testRoCEUnhealthyRule},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}

	oldNode := &corev1.Node{
		Name:   "gn-5090-01",
		Labels: makeRealisticGPULabels(testPoolH100, 1700000001),
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse},
				{Type: "GPUUnhealthy", Status: corev1.ConditionFalse},
			},
		},
	}

	// TransformNodeForCache strips nvidia.com/gfd.timestamp.
	transformed, err := TransformNodeForCache(oldNode.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := transformed.(*corev1.Node).Labels[gfdTimestampLabel]; exists {
		t.Fatal("expected TransformNodeForCache to strip nvidia.com/gfd.timestamp")
	}

	// PolicyStore.NodeEventHandler ignores GFD timestamp tick + unrelated NFD label updates.
	handler := store.NodeEventHandler()
	handler.OnAdd(oldNode, false)
	verBefore := store.StatsVersion()

	gfdTick := oldNode.DeepCopy()
	gfdTick.Labels[gfdTimestampLabel] = "1700000061"
	gfdTick.Labels["feature.node.kubernetes.io/cpu-cpuid.FEAT_00"] = "false"
	// Also flip an unwatched condition (DiskPressure) and Ready.
	gfdTick.Status.Conditions[1].Status = corev1.ConditionTrue
	handler.OnUpdate(oldNode, gfdTick)
	if store.StatsVersion() != verBefore {
		t.Fatalf("expected PolicyStore to ignore GFD timestamp noise, StatsVersion changed %d -> %d",
			verBefore, store.StatsVersion())
	}

	// NodeConditionReconciler.EventPredicate ignores both GFD timestamp tick AND unwatched condition flips.
	rec := &NodeConditionReconciler{Policies: store}
	pred := rec.EventPredicate()
	if pred.Update(event.UpdateEvent{ObjectOld: oldNode, ObjectNew: gfdTick}) {
		t.Fatal("expected NodeConditionReconciler.EventPredicate to drop GFD timestamp + unwatched condition update")
	}

	// Flipping a watched condition (GPUUnhealthy=True) MUST pass the predicate immediately.
	faultNode := gfdTick.DeepCopy()
	faultNode.Status.Conditions[2].Status = corev1.ConditionTrue
	if !pred.Update(event.UpdateEvent{ObjectOld: gfdTick, ObjectNew: faultNode}) {
		t.Fatal("expected NodeConditionReconciler.EventPredicate to admit watched condition flip")
	}
}

func TestWave3ResolveForNodeO1AndStaleLabelSafety(t *testing.T) {
	defaultSel, err := labels.Parse("pool-default=true")
	if err != nil {
		t.Fatal(err)
	}
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1, PoolSelector: defaultSel},
	})
	for i := range 20 {
		pol := &nhv1alpha1.NodeHealthPolicy{
			Name:       fmt.Sprintf("pool-%02d", i),
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority:     int32(100 - i),
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: fmt.Sprintf("p%02d", i)}},
			},
		}
		if err := store.UpsertPolicy(pol); err != nil {
			t.Fatal(err)
		}
	}

	const cacheNodeName = "gn-cache-01"
	node := &corev1.Node{
		Name:   cacheNodeName,
		Labels: map[string]string{testPoolKey: "p15"},
	}
	store.UpdateNode(node)

	// Hit O(1) cache.
	res, ok := store.ResolveForNode(node)
	if !ok || res.PolicyName != "pool-15" {
		t.Fatalf("expected pool-15, got name=%q ok=%v", res.PolicyName, ok)
	}

	// Pass an older/different label snapshot with the SAME node name (as in UpdateEvent ObjectOld vs ObjectNew):
	// watched label hash mismatch MUST prevent returning the stale cached owner!
	oldCopy := &corev1.Node{
		Name:   cacheNodeName,
		Labels: map[string]string{testPoolKey: "unmatched"},
	}
	resOld, okOld := store.ResolveForNode(oldCopy)
	if okOld || resOld.PolicyName != "" {
		t.Fatalf("expected unmatched for oldCopy with different watched labels, got name=%q ok=%v", resOld.PolicyName, okOld)
	}

	// Promoted to higher-priority policy via label change MUST resolve immediately.
	promoted := &corev1.Node{
		Name:   cacheNodeName,
		Labels: map[string]string{testPoolKey: "p02"},
	}
	resPromoted, okPromoted := store.ResolveForNode(promoted)
	if !okPromoted || resPromoted.PolicyName != "pool-02" {
		t.Fatalf("expected pool-02 for promoted labels, got name=%q ok=%v", resPromoted.PolicyName, okPromoted)
	}
}

func TestWave3ReindexNodesBatchSwapPreservesReservations(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "batch-pool",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(50)), MinAllowed: new(int32(1))},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}

	n1 := &corev1.Node{Name: "b-1", Labels: map[string]string{testPoolKey: testPoolH100}}
	n2 := &corev1.Node{Name: "b-2", Labels: map[string]string{testPoolKey: testPoolH100}}
	store.ReindexNodes([]corev1.Node{*n1, *n2})

	// Reserve the single allowed slot for b-1.
	eff, ok := store.ResolveForNode(n1)
	if !ok {
		t.Fatal("expected b-1 to match batch-pool")
	}
	if allowed, reason, err := eff.Budget.CanQuarantine(n1); err != nil || !allowed {
		t.Fatalf("expected b-1 reservation allowed, got ok=%v reason=%q err=%v", allowed, reason, err)
	}

	// Reindex again; active reservation for b-1 must be preserved so b-2 stays blocked.
	store.ReindexNodes([]corev1.Node{*n1, *n2})
	if allowed, _, err := eff.Budget.CanQuarantine(n2); err != nil || allowed {
		t.Fatalf("expected b-2 blocked while b-1 reservation preserved across batch ReindexNodes, got allowed=%v err=%v", allowed, err)
	}
}

func TestWave3DeterministicShardingAcrossControllers(t *testing.T) {
	const shardCount = 4
	counts := make([]int, shardCount)
	for i := range 1000 {
		name := fmt.Sprintf("gpu-node-%04d", i)
		owners := 0
		for sid := range shardCount {
			sc := ShardConfig{ID: sid, Count: shardCount}
			if sc.OwnsNode(name) {
				owners++
				counts[sid]++
			}
		}
		if owners != 1 {
			t.Fatalf("node %s owned by %d shards, want exactly 1", name, owners)
		}
	}
	for sid, cnt := range counts {
		if cnt < 180 || cnt > 320 {
			t.Fatalf("shard %d has unbalanced node count %d/1000", sid, cnt)
		}
	}

	// Find one node owned by shard 0 and one node owned by shard 1.
	var ownedName, foreignName string
	shard0 := ShardConfig{ID: 0, Count: 2}
	for i := range 100 {
		name := fmt.Sprintf("shard-node-%d", i)
		if shard0.OwnsNode(name) && ownedName == "" {
			ownedName = name
		} else if !shard0.OwnsNode(name) && foreignName == "" {
			foreignName = name
		}
		if ownedName != "" && foreignName != "" {
			break
		}
	}

	s := testScheme(t)
	rules, _ := ParseConditionRules([]string{testXidTrueCond})
	ownedNode := makeNode(ownedName, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	foreignNode := makeNode(foreignName, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	foreignRep := &nhv1alpha1.NodeReport{
		Name: "rep-foreign",
		Spec: nhv1alpha1.NodeReportSpec{NodeName: foreignName, Severity: nhv1alpha1.SeverityConfirmed, SkipDiagnostic: true, Reason: testNCCLReason},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(ownedNode, foreignNode, foreignRep).
		WithStatusSubresource(foreignRep).Build()

	store := NewStaticPolicyStore(ResolvedPolicy{
		UnhealthyConditions: rules,
		DrainEnabled:        true,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	store.SetShard(shard0)
	store.UpdateNode(ownedNode)
	store.UpdateNode(foreignNode)

	if got := store.defaultTracker.PoolSize(); got != 1 {
		t.Fatalf("expected shard0 PolicyStore to track only 1 owned node, got %d", got)
	}

	condRec := &NodeConditionReconciler{Client: c, Policies: store, Shard: shard0}
	if condRec.EventPredicate().Create(event.CreateEvent{Object: foreignNode}) {
		t.Fatal("expected NodeConditionReconciler predicate to drop foreign shard node")
	}
	if _, err := condRec.Reconcile(context.Background(), ctrl.Request{Name: foreignName}); err != nil {
		t.Fatal(err)
	}

	repRec := &NodeReportReconciler{Client: c, Scheme: s, Policies: store, Shard: shard0}
	if repRec.EventPredicate().Create(event.CreateEvent{Object: foreignRep}) {
		t.Fatal("expected NodeReportReconciler predicate to drop foreign shard report")
	}
	if _, err := repRec.Reconcile(context.Background(), ctrl.Request{Name: foreignRep.Name}); err != nil {
		t.Fatal(err)
	}

	drainRec := &NodeDrainReconciler{Client: c, PodReader: c, Policies: store, Shard: shard0}
	EnsureTaint(foreignNode, DefaultUnhealthyTaintKey, TaintValueTrue)
	if drainRec.EventPredicate().Create(event.CreateEvent{Object: foreignNode}) {
		t.Fatal("expected NodeDrainReconciler predicate to drop foreign shard node")
	}
}

func TestWave3ReportGCJitterSpread(t *testing.T) {
	ttl := 72 * time.Hour
	seen := make(map[time.Duration]struct{}, 64)
	for i := range 64 {
		j := reportGCJitter(fmt.Sprintf("storm-report-%03d", i), ttl)
		if j < 0 || j >= 5*time.Minute {
			t.Fatalf("jitter %v out of [0, 5m) bounds", j)
		}
		seen[j] = struct{}{}
	}
	if len(seen) < 32 {
		t.Fatalf("expected diverse deterministic GC jitter spread, got only %d distinct values out of 64", len(seen))
	}
	if got := reportGCJitter("short-ttl", 10*time.Second); got != 0 {
		t.Fatalf("expected zero jitter for sub-minute TTL, got %v", got)
	}
}
