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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
)

func benchScheme(b *testing.B) *runtime.Scheme {
	b.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	if err := nhv1alpha1.AddToScheme(s); err != nil {
		b.Fatal(err)
	}
	return s
}

func makeHeavyNodes(n int) []client.Object {
	objs := make([]client.Object, n)
	images := make([]corev1.ContainerImage, 40)
	for j := range images {
		images[j] = corev1.ContainerImage{
			Names:     []string{fmt.Sprintf("registry.example.com/ml/training-image-%02d:v1.2.%d", j, j)},
			SizeBytes: 5 * 1024 * 1024 * 1024,
		}
	}
	lastApplied := strings.Repeat(`{"key":"value","nested":{"a":1,"b":2}},`, 40)
	for i := range n {
		node := &corev1.Node{
			Name:   fmt.Sprintf("gpu-node-%05d", i),
			Labels: map[string]string{"node-role.kubernetes.io/gpu": annotationValueTrue, HostnameLabel: fmt.Sprintf("gpu-node-%05d", i)},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/last-applied-configuration": lastApplied,
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{
				Manager:    "kubelet",
				Operation:  metav1.ManagedFieldsOperationUpdate,
				APIVersion: "v1",
				FieldsType: "FieldsV1",
				FieldsV1:   metav1.NewFieldsV1(`{"f:status":{"f:addresses":{},"f:conditions":{},"f:images":{},"f:nodeInfo":{}}}`),
			}},
			Spec: corev1.NodeSpec{
				PodCIDR:  fmt.Sprintf("10.244.%d.0/24", i%256),
				PodCIDRs: []string{fmt.Sprintf("10.244.%d.0/24", i%256)},
			},
			Status: corev1.NodeStatus{
				Images: images,
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue, Message: "kubelet is posting ready status", Reason: "KubeletReady"},
					{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse, Message: "kubelet has sufficient memory available"},
					{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse, Message: "kubelet has no disk pressure"},
					{Type: corev1.NodePIDPressure, Status: corev1.ConditionFalse, Message: "kubelet has sufficient PID available"},
					{Type: testXidCond, Status: corev1.ConditionFalse, Message: "No fatal GPU Xid error detected"},
					{Type: benchRDMACondType, Status: corev1.ConditionFalse, Message: "RDMA link is healthy"},
				},
				Addresses: []corev1.NodeAddress{
					{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("10.0.%d.%d", i/256, i%256)},
					{Type: corev1.NodeHostName, Address: fmt.Sprintf("gpu-node-%05d", i)},
				},
			},
		}
		if i == 0 {
			EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)
		}
		objs[i] = node
	}
	return objs
}

func makeBenchReports(n int, now time.Time) []client.Object {
	objs := make([]client.Object, n)
	for i := range n {
		nodeIdx := i / 2
		objs[i] = &nhv1alpha1.NodeReport{
			Name:              fmt.Sprintf("rep-%05d", i),
			CreationTimestamp: metav1.NewTime(now),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: fmt.Sprintf("gpu-node-%05d", nodeIdx),
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  fmt.Sprintf("ns/task-%d", i%3),
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase: nhv1alpha1.ReportPhasePending,
			},
		}
	}
	return objs
}

func BenchmarkQuarantineBudget_CanQuarantine(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("%d_nodes_tracker_o1", n), func(b *testing.B) {
			nodes := makeHeavyNodes(n)
			tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
			for _, obj := range nodes {
				tracker.UpdateNode(obj.(*corev1.Node))
			}
			budget := QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1, Tracker: tracker}
			target := nodes[n-1].(*corev1.Node)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ok, _, err := budget.CanQuarantine(target)
				if err != nil || !ok {
					b.Fatalf("unexpected result: ok=%v err=%v", ok, err)
				}
				budget.ReleaseReservation(target.Name)
			}
		})
	}
	b.Run("10000_nodes_suspected_subcap_o1", func(b *testing.B) {
		nodes := makeHeavyNodes(10000)
		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		tracker.SetBudgetParams(10, 1)
		tracker.SetSuspectedBudgetParams(5, 1)
		for _, obj := range nodes {
			tracker.UpdateNode(obj.(*corev1.Node))
		}
		budget := QuarantineBudget{
			MaxUnhealthyPercent: 10,
			MinAllowed:          1,
			MaxSuspectedPercent: new(5),
			MaxSuspectedMin:     1,
			Tracker:             tracker,
		}
		target := nodes[len(nodes)-1].(*corev1.Node)

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			ok, _, err := budget.CanQuarantineFor(target, QuarantineTierSuspected)
			if err != nil || !ok {
				b.Fatalf("unexpected result: ok=%v err=%v", ok, err)
			}
			budget.ReleaseReservation(target.Name)
		}
	})
}

func BenchmarkNodeCondition_HeartbeatSteadyState(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("%d_nodes_unfiltered_reconcile", n), func(b *testing.B) {
			s := benchScheme(b)
			nodes := makeHeavyNodes(n)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(nodes...).Build()
			rules, _ := ParseConditionRules([]string{testXidTrueCond, "RDMALinkDown=True", testGPUHealthyFalseCond})
			store := NewStaticPolicyStore(ResolvedPolicy{
				UnhealthyConditions: rules,
				Budget:              QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
			})
			for _, obj := range nodes {
				store.UpdateNode(obj.(*corev1.Node))
			}
			r := &NodeConditionReconciler{
				Client:   c,
				Policies: store,
			}
			ctx := context.Background()
			req := ctrl.Request{Name: nodes[n-1].GetName()}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d_nodes_predicate_filtered", n), func(b *testing.B) {
			nodes := makeHeavyNodes(n)
			rules, _ := ParseConditionRules([]string{testXidTrueCond, "RDMALinkDown=True", testGPUHealthyFalseCond})
			r := &NodeConditionReconciler{Policies: NewStaticPolicyStore(ResolvedPolicy{UnhealthyConditions: rules})}
			pred := r.EventPredicate()
			oldNode := nodes[n-1].(*corev1.Node)
			newNode := oldNode.DeepCopy()
			newNode.Status.Conditions[0].LastHeartbeatTime = metav1.Now()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if pred.Update(event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}) {
					b.Fatal("expected heartbeat filtered out")
				}
			}
		})
	}
}

func BenchmarkNodeReport_ListForNode(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("%d_reports_unindexed", n), func(b *testing.B) {
			s := benchScheme(b)
			now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
			reps := makeBenchReports(n, now)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(reps...).Build()
			r := &NodeReportReconciler{Client: c, UseNodeIndex: false}
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				items, err := r.listReportsForNode(ctx, "gpu-node-00010")
				if err != nil || len(items) == 0 {
					b.Fatalf("items=%d err=%v", len(items), err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d_reports_informer_indexer", n), func(b *testing.B) {
			now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
			reps := makeBenchReports(n, now)
			indexer := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
				NodeNameIndexField: func(obj any) ([]string, error) {
					rep := obj.(*nhv1alpha1.NodeReport)
					if rep.Spec.NodeName == "" {
						return nil, nil
					}
					return []string{rep.Spec.NodeName}, nil
				},
			})
			for _, obj := range reps {
				if err := indexer.Add(obj); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				items, err := indexer.ByIndex(NodeNameIndexField, "gpu-node-00010")
				if err != nil || len(items) == 0 {
					b.Fatalf("items=%d err=%v", len(items), err)
				}
			}
		})
	}
}

func BenchmarkMetricsCollector(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("%d_nodes_and_reports_tracker_o1", n), func(b *testing.B) {
			now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
			nodes := makeHeavyNodes(n)
			reps := makeBenchReports(n, now)
			poolTracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
			for _, obj := range nodes {
				poolTracker.UpdateNode(obj.(*corev1.Node))
			}
			repTracker := NewReportTracker()
			for _, obj := range reps {
				repTracker.UpdateReport(obj.(*nhv1alpha1.NodeReport))
			}
			reg := prometheus.NewRegistry()
			reg.MustRegister(&metrics.Collector{
				NodeStats:   poolTracker,
				ReportStats: repTracker,
			})

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := reg.Gather(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkNodeCacheCopy(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("%d_nodes_raw", n), func(b *testing.B) {
			nodes := makeHeavyNodes(n)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				for _, obj := range nodes {
					_ = obj.(*corev1.Node).DeepCopy()
				}
			}
		})
		b.Run(fmt.Sprintf("%d_nodes_transformed", n), func(b *testing.B) {
			nodes := makeHeavyNodes(n)
			transformed := make([]*corev1.Node, len(nodes))
			for i, obj := range nodes {
				res, err := TransformNodeForCache(obj.(*corev1.Node).DeepCopy())
				if err != nil {
					b.Fatal(err)
				}
				transformed[i] = res.(*corev1.Node)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				for _, node := range transformed {
					_ = node.DeepCopy()
				}
			}
		})
	}
}

const (
	benchPoolLabelKey = "node-pool"
	benchRDMACond     = "RDMALinkDown=True"
	benchRDMACondType = "RDMALinkDown"
	benchScaleNodes   = 100000
)

func makeBenchPolicies(b *testing.B, count int) *PolicyStore {
	b.Helper()
	defaults := ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
	}
	store := NewPolicyStore(defaults, nil)
	for i := range count {
		pol := &nhv1alpha1.NodeHealthPolicy{
			Name:       fmt.Sprintf("pool-policy-%02d", i),
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority: int32(count - i),
				NodeSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						benchPoolLabelKey: fmt.Sprintf("pool-%02d", i),
					},
				},
				UnhealthyConditions: []string{testXidTrueCond, benchRDMACond},
				Budget: &nhv1alpha1.BudgetSpec{
					MaxUnhealthyPercent: new(int32(5)),
					MinAllowed:          new(int32(1)),
				},
			},
		}
		if err := store.UpsertPolicy(pol); err != nil {
			b.Fatalf("upsert policy %d: %v", i, err)
		}
	}
	return store
}

func makeLightPoolNodes(pools int) []*corev1.Node {
	nodes := make([]*corev1.Node, benchScaleNodes)
	for i := range benchScaleNodes {
		name := fmt.Sprintf("gpu-node-%06d", i)
		nodes[i] = &corev1.Node{
			Name: name,
			Labels: map[string]string{
				benchPoolLabelKey: fmt.Sprintf("pool-%02d", i%pools),
				HostnameLabel:     name,
			},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
					{Type: testXidCond, Status: corev1.ConditionFalse},
					{Type: benchRDMACondType, Status: corev1.ConditionFalse},
				},
			},
		}
	}
	return nodes
}

func BenchmarkNodeHeartbeatPredicate100k(b *testing.B) {
	const numPolicies = 50
	store := makeBenchPolicies(b, numPolicies)
	nodes := makeLightPoolNodes(numPolicies)
	r := &NodeConditionReconciler{Policies: store}
	pred := r.EventPredicate()

	oldNode := nodes[benchScaleNodes/2]
	newNode := oldNode.DeepCopy()
	newNode.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	upd := event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if pred.Update(upd) {
			b.Fatal("expected heartbeat filtered out")
		}
	}
}

func BenchmarkPolicyStoreHeartbeat100k(b *testing.B) {
	const numPolicies = 50
	store := makeBenchPolicies(b, numPolicies)
	nodes := makeLightPoolNodes(numPolicies)
	handler := store.NodeEventHandler()

	oldNode := nodes[benchScaleNodes/2]
	handler.OnAdd(oldNode, false)
	newNode := oldNode.DeepCopy()
	newNode.Status.Conditions[0].LastHeartbeatTime = metav1.Now()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		handler.OnUpdate(oldNode, newNode)
	}
}

func BenchmarkPolicyStoreResolve100k(b *testing.B) {
	for _, numPolicies := range []int{20, 100} {
		b.Run(fmt.Sprintf("%d_policies", numPolicies), func(b *testing.B) {
			store := makeBenchPolicies(b, numPolicies)
			nodes := makeLightPoolNodes(numPolicies)
			for _, n := range nodes {
				store.UpdateNode(n)
			}

			b.ReportAllocs()
			b.ResetTimer()
			idx := 0
			for b.Loop() {
				pol, matched := store.ResolveForNode(nodes[idx%benchScaleNodes])
				if !matched || pol.PolicyName == "" {
					b.Fatalf("expected matched policy for node %d, got matched=%v name=%q", idx%benchScaleNodes, matched, pol.PolicyName)
				}
				idx++
			}
		})
	}
}

func BenchmarkParseAllDiagnosticMetrics(b *testing.B) {
	var sb strings.Builder
	for i := range 500 {
		fmt.Fprintf(&sb, "# %10d  %10d  float  sum  -1  0.00  185.12  184.90  0  0.00  186.00  185.50  0\n", 8<<20, i)
	}
	sb.WriteString("# Avg bus bandwidth    : 185.50\n")
	payload := sb.String()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ms := ParseAllDiagnosticMetrics(payload)
		if len(ms) != 1 || ms[0].Value != "185.5" {
			b.Fatalf("unexpected parse: %+v", ms)
		}
	}
}

func BenchmarkGFDTimestampNoise100k(b *testing.B) {
	const numPolicies = 50
	store := makeBenchPolicies(b, numPolicies)
	oldNode := &corev1.Node{
		Name:   "gpu-node-050000",
		Labels: makeRealisticGPULabels("pool-25", 1700000001),
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse},
				{Type: testXidCond, Status: corev1.ConditionFalse},
				{Type: benchRDMACondType, Status: corev1.ConditionFalse},
			},
		},
	}
	newNode := oldNode.DeepCopy()
	newNode.Labels[gfdTimestampLabel] = "1700000061"
	newNode.Status.Conditions[0].LastHeartbeatTime = metav1.Now()

	b.Run("node_condition_predicate", func(b *testing.B) {
		r := &NodeConditionReconciler{Policies: store}
		pred := r.EventPredicate()
		upd := event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if pred.Update(upd) {
				b.Fatal("expected GFD timestamp noise filtered out")
			}
		}
	})

	b.Run("policy_store_handler", func(b *testing.B) {
		handler := store.NodeEventHandler()
		handler.OnAdd(oldNode, false)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			handler.OnUpdate(oldNode, newNode)
		}
	})
}

func BenchmarkReindexNodes100k(b *testing.B) {
	const numPolicies = 100
	store := makeBenchPolicies(b, numPolicies)
	rawNodes := makeLightPoolNodes(numPolicies)
	nodeSlice := make([]corev1.Node, benchScaleNodes)
	for i, n := range rawNodes {
		nodeSlice[i] = *n
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		store.ReindexNodes(nodeSlice)
	}
}

func BenchmarkPoolTrackerMemory100k(b *testing.B) {
	nodes := makeLightPoolNodes(10)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
		batch := make(map[string]uint8, benchScaleNodes)
		for _, n := range nodes {
			batch[n.Name] = nodeFlagInPool
		}
		tracker.ReplaceNodes(batch)
		if tracker.PoolSize() != benchScaleNodes {
			b.Fatalf("expected %d nodes, got %d", benchScaleNodes, tracker.PoolSize())
		}
	}
}

func BenchmarkPolicyStoreResolveCold100k(b *testing.B) {
	const numPolicies = 100
	store := makeBenchPolicies(b, numPolicies)
	nodes := makeLightPoolNodes(numPolicies)
	// Intentionally leave ownerShards cold to benchmark inverted equality selector index directly.

	b.ReportAllocs()
	b.ResetTimer()
	idx := 0
	for b.Loop() {
		pol, matched := store.ResolveForNode(nodes[idx%benchScaleNodes])
		if !matched || pol.PolicyName == "" {
			b.Fatalf("expected matched policy for cold node %d", idx%benchScaleNodes)
		}
		idx++
	}
}

func BenchmarkReindexFromStore100k(b *testing.B) {
	const numPolicies = 100
	store := makeBenchPolicies(b, numPolicies)
	rawNodes := makeLightPoolNodes(numPolicies)
	indexer := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
	for _, n := range rawNodes {
		if err := indexer.Add(n); err != nil {
			b.Fatal(err)
		}
	}
	store.SetNodeStore(indexer)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !store.ReindexFromStore() {
			b.Fatal("expected ReindexFromStore to run")
		}
	}
}
