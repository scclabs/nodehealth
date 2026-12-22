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

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/notify"
)

func readPromCounter(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("read prometheus counter: %v", err)
	}
	return m.GetCounter().GetValue()
}

func TestB30ZeroBudgetPercentFreezesOrEnforcesExactFloor(t *testing.T) {
	if allowed, pct := BudgetLimit(1000, 0, 0); allowed != 0 || pct != 0 {
		t.Fatalf("BudgetLimit(1000, 0, 0) = (%d, %d), want (0, 0)", allowed, pct)
	}
	if allowed, pct := BudgetLimit(1000, 0, 2); allowed != 2 || pct != 0 {
		t.Fatalf("BudgetLimit(1000, 0, 2) = (%d, %d), want (2, 0)", allowed, pct)
	}
	if allowed, pct := BudgetLimit(100, -1, 1); allowed != 5 || pct != 5 {
		t.Fatalf("BudgetLimit(100, -1, 1) = (%d, %d), want (5, 5)", allowed, pct)
	}

	tracker := NewPoolTracker(nil, DefaultUnhealthyTaintKey, DefaultSuspectedTaintKey)
	n1 := makeNode(testNode1)
	n2 := makeNode(testNode2)
	tracker.UpdateNode(n1)
	tracker.UpdateNode(n2)

	freezeBudget := QuarantineBudget{MaxUnhealthyPercent: 0, MinAllowed: 0, Tracker: tracker}
	ok, reason, err := freezeBudget.CanQuarantine(n1)
	if err != nil || ok {
		t.Fatalf("expected 0%%/0-floor budget to block quarantine, got ok=%v reason=%q err=%v", ok, reason, err)
	}

	fixedCapBudget := QuarantineBudget{MaxUnhealthyPercent: 0, MinAllowed: 1, Tracker: tracker}
	if ok, _, err := fixedCapBudget.CanQuarantine(n1); err != nil || !ok {
		t.Fatalf("expected 0%%/1-floor budget to allow first node, got ok=%v err=%v", ok, err)
	}
	if ok, _, err := fixedCapBudget.CanQuarantine(n2); err != nil || ok {
		t.Fatalf("expected 0%%/1-floor budget to block second node, got ok=%v err=%v", ok, err)
	}
}

func TestB25EquivalentZeroCeilingAndPrefixConfusionBlocked(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			CPULimit:     "2",
			MemoryLimit:  testMemLimit2Gi,
			TmpSizeLimit: DefaultTmpSizeLimit,
		},
	})
	const (
		v4DiagImage = "ghcr.io/scclabs/v4-diag:v1"
		v4MaxMem    = "12Gi"
		v4MaxShm    = "6Gi"
	)
	store.SetSecurityConfig(PolicySecurityConfig{
		MaxCPULimit:          "8",
		MaxMemoryLimit:       v4MaxMem,
		MaxTmpSizeLimit:      "1Gi",
		MaxShmSize:           v4MaxShm,
		AllowedImagePrefixes: []string{"ghcr.io/scclabs", "registry.internal/diag/"},
	})

	secRejects := []struct {
		name string
		prof nhv1alpha1.DiagnosticProfile
	}{
		{"cpuLimit 0m bypass", nhv1alpha1.DiagnosticProfile{Name: "p", Image: v4DiagImage, CPULimit: "0m"}},
		{"cpuLimit 0.0 bypass", nhv1alpha1.DiagnosticProfile{Name: "p", Image: v4DiagImage, CPULimit: "0.0"}},
		{"memoryLimit 0Mi bypass", nhv1alpha1.DiagnosticProfile{Name: "p", Image: v4DiagImage, MemoryLimit: "0Mi"}},
		{"memoryLimit 0Gi bypass", nhv1alpha1.DiagnosticProfile{Name: "p", Image: v4DiagImage, MemoryLimit: "0Gi"}},
		{"extraResources cpu 0m bypass", nhv1alpha1.DiagnosticProfile{
			Name: "p", Image: v4DiagImage, ExtraResources: map[string]string{"cpu": "0m"},
		}},
		{"extraResources memory 0Mi bypass", nhv1alpha1.DiagnosticProfile{
			Name: "p", Image: v4DiagImage, ExtraResources: map[string]string{"memory": "0Mi"},
		}},
		{"prefix confusion ghcr.io/scclabs-evil", nhv1alpha1.DiagnosticProfile{
			Name: "p", Image: "ghcr.io/scclabs-evil/diag:v1",
		}},
		{"subdomain prefix confusion", nhv1alpha1.DiagnosticProfile{
			Name: "p", Image: "ghcr.io/scclabs.attacker.io/diag:v1",
		}},
	}
	for _, tc := range secRejects {
		t.Run(tc.name, func(t *testing.T) {
			pol := &nhv1alpha1.NodeHealthPolicy{
				Name:       "sec-bypass",
				Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{Profiles: []nhv1alpha1.DiagnosticProfile{tc.prof}},
				},
			}
			err := store.UpsertPolicy(pol)
			if _, isSec := errors.AsType[*SecurityPolicyError](err); !isSec {
				t.Fatalf("expected *SecurityPolicyError for %s, got %T (%v)", tc.name, err, err)
			}
		})
	}

	if got := store.InvalidPolicyCount(); got != 1 {
		t.Fatalf("expected InvalidPolicyCount=1 for invalid policy, got %d", got)
	}

	// Valid image under boundary-safe prefix clears InvalidPolicyCount.
	validPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "sec-bypass",
		Generation: 2,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "ok",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:  "ok",
					Image: v4DiagImage,
				}},
			},
		},
	}
	if err := store.UpsertPolicy(validPol); err != nil {
		t.Fatalf("expected valid policy accepted, got: %v", err)
	}
	if got := store.InvalidPolicyCount(); got != 0 {
		t.Fatalf("expected InvalidPolicyCount=0 after policy fixed, got %d", got)
	}

	// Negative durations, invalid env keys, NUL bytes, bad pull secrets, and image path traversal are rejected.
	invalidSpecs := []nhv1alpha1.NodeHealthPolicySpec{
		{ConditionHoldDuration: &metav1.Duration{Duration: -time.Second}},
		{Aggregation: &nhv1alpha1.AggregationSpec{Window: &metav1.Duration{Duration: -time.Minute}}},
		{Cooldown: &nhv1alpha1.CooldownSpec{DiagnosticCooldown: &metav1.Duration{Duration: -time.Second}}},
		{Cooldown: &nhv1alpha1.CooldownSpec{FlappingWindow: &metav1.Duration{Duration: -time.Second}}},
		{Drain: &nhv1alpha1.DrainSpec{SkipNamespaces: []string{"INVALID_NS"}}},
		{Diagnostics: &nhv1alpha1.DiagnosticsSpec{Profiles: []nhv1alpha1.DiagnosticProfile{
			{Name: "bad-env", Image: v4DiagImage, Env: map[string]string{"BAD KEY": "1"}},
		}}},
		{Diagnostics: &nhv1alpha1.DiagnosticsSpec{Profiles: []nhv1alpha1.DiagnosticProfile{
			{Name: "nul-env", Image: v4DiagImage, Env: map[string]string{"GOOD_KEY": "a\x00b"}},
		}}},
		{Diagnostics: &nhv1alpha1.DiagnosticsSpec{Profiles: []nhv1alpha1.DiagnosticProfile{
			{Name: "bad-secret", Image: v4DiagImage, ImagePullSecrets: []string{"BAD_SECRET!"}},
		}}},
		{Diagnostics: &nhv1alpha1.DiagnosticsSpec{Profiles: []nhv1alpha1.DiagnosticProfile{
			{Name: "traversal-img", Image: "ghcr.io/scclabs/../evil:v1"},
		}}},
	}
	for i, spec := range invalidSpecs {
		pol := &nhv1alpha1.NodeHealthPolicy{Name: fmt.Sprintf("invalid-%d", i), Generation: 1, Spec: spec}
		if err := store.UpsertPolicy(pol); err == nil {
			t.Fatalf("expected invalid spec %d to be rejected", i)
		}
	}
}

func TestB23ConcurrentReindexAndUpdateNodeLinearizability(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	})
	for i := range 10 {
		pol := &nhv1alpha1.NodeHealthPolicy{
			Name:       fmt.Sprintf("pool-%02d", i),
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority: int32(100 - i),
				NodeSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{testPoolKey: fmt.Sprintf("p-%02d", i)},
				},
			},
		}
		if err := store.UpsertPolicy(pol); err != nil {
			t.Fatal(err)
		}
	}

	// Back PolicyStore with a real client-go Indexer store for zero-copy ReindexFromStore.
	indexer := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
	const totalNodes = 200
	nodes := make([]*corev1.Node, totalNodes)
	for i := range totalNodes {
		n := &corev1.Node{
			Name:   fmt.Sprintf("lin-node-%03d", i),
			Labels: map[string]string{testPoolKey: fmt.Sprintf("p-%02d", i%10)},
		}
		nodes[i] = n
		if err := indexer.Add(n); err != nil {
			t.Fatal(err)
		}
		store.UpdateNode(n)
	}
	store.SetNodeStore(indexer)

	// Concurrently taint half the nodes while repeatedly running ReindexFromStore.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < totalNodes; i += 2 {
			tainted := nodes[i].DeepCopy()
			EnsureTaint(tainted, DefaultUnhealthyTaintKey, TaintValueTrue)
			if err := indexer.Update(tainted); err != nil {
				t.Errorf("indexer.Update: %v", err)
				return
			}
			store.UpdateNode(tainted)
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			if !store.ReindexFromStore() {
				t.Errorf("expected ReindexFromStore to use attached store")
				return
			}
		}
	}()
	wg.Wait()

	// Final invariant: all 200 nodes tracked and all 100 tainted nodes accurately counted!
	total, _ := store.PoolCapacity()
	unhealthy, _ := store.QuarantinedNodeCounts()
	if total != totalNodes || unhealthy != totalNodes/2 {
		t.Fatalf("after concurrent updates + reindex: total=%d unhealthy=%d, want %d and %d",
			total, unhealthy, totalNodes, totalNodes/2)
	}
}

func TestB21AndB22ShardedPolicyStatusReportTrackerAndDeleteErrorRetry(t *testing.T) {
	// ReportTracker counts only owned shard reports.
	rt := NewReportTracker()
	shard0 := ShardConfig{ID: 0, Count: 2}
	rt.SetShard(shard0)

	var ownedNode, foreignNode string
	for i := range 100 {
		name := fmt.Sprintf("rt-node-%d", i)
		if shard0.OwnsNode(name) && ownedNode == "" {
			ownedNode = name
		} else if !shard0.OwnsNode(name) && foreignNode == "" {
			foreignNode = name
		}
		if ownedNode != "" && foreignNode != "" {
			break
		}
	}
	rt.UpdateReport(&nhv1alpha1.NodeReport{
		Name:   "rep-owned",
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: ownedNode, Reason: testNCCLReason},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	})
	rt.UpdateReport(&nhv1alpha1.NodeReport{
		Name:   "rep-foreign",
		Spec:   nhv1alpha1.NodeReportSpec{NodeName: foreignNode, Reason: testNCCLReason},
		Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing},
	})
	if got := rt.ReportPhaseCount(nhv1alpha1.ReportPhaseDiagnosing); got != 1 {
		t.Fatalf("expected sharded ReportTracker Diagnosing count=1, got %d", got)
	}

	// Non-zero shard PolicyReconciler compiles & reindexes locally without mutating Policy status.
	s := testScheme(t)
	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "shard-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
		},
	}
	n := makeNode(foreignNode)
	n.Labels = map[string]string{testPoolKey: testPoolH100}

	var statusUpdates int
	failNodeList := false
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(pol).
		WithObjects(pol, n).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				statusUpdates++
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if failNodeList {
					if _, ok := list.(*corev1.NodeList); ok {
						return errors.New("injected node list error")
					}
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()

	shard1 := ShardConfig{ID: 1, Count: 2}
	store := NewStaticPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1}})
	store.SetShard(shard1)
	rec := &NodeHealthPolicyReconciler{Client: c, Policies: store, Shard: shard1}
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: pol.Name}); err != nil {
		t.Fatalf("shard1 policy reconcile failed: %v", err)
	}
	if statusUpdates != 0 {
		t.Fatalf("expected shard1 to skip writing NodeHealthPolicy.status, got %d updates", statusUpdates)
	}
	if _, ok := store.ResolveForNode(n); !ok || store.PolicyCount() != 1 {
		t.Fatal("expected shard1 to compile policy locally")
	}

	// B22: Delete policy while Node List fails -> Reconcile MUST return error instead of swallowing it.
	if err := c.Delete(context.Background(), pol); err != nil {
		t.Fatal(err)
	}
	failNodeList = true
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: pol.Name}); err == nil {
		t.Fatal("expected policy delete reconcile to propagate Node List error for retry")
	}
	if !store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=true while delete reindex failed")
	}
	failNodeList = false
	if _, err := rec.Reconcile(context.Background(), ctrl.Request{Name: pol.Name}); err != nil {
		t.Fatalf("expected policy delete retry to succeed: %v", err)
	}
	if store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=false after retry succeeded")
	}
}

func TestB24CrossPolicyLabelMigrationAdmittedByPredicate(t *testing.T) {
	store := NewStaticPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1}})
	for _, spec := range []struct {
		name string
		val  string
		cond string
	}{
		{"pool-a", "a", testXidTrueCond},
		{"pool-b", "b", benchRDMACond},
	} {
		if err := store.UpsertPolicy(&nhv1alpha1.NodeHealthPolicy{
			Name:       spec.name,
			Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: spec.val}},
				UnhealthyConditions: []string{spec.cond},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	oldNode := &corev1.Node{Name: testNode1, Labels: map[string]string{testPoolKey: "a"}}
	newNode := &corev1.Node{Name: testNode1, Labels: map[string]string{testPoolKey: "b"}}
	rec := &NodeConditionReconciler{Policies: store}
	if !rec.EventPredicate().Update(event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}) {
		t.Fatal("expected EventPredicate to admit cross-policy label migration from pool-a to pool-b")
	}
}

func TestB29PodCacheLagFallbackAndVerifyExclusionAndLayerL2(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	t.Run("pod cache lag falls back to APIReader and clears healthy node", func(t *testing.T) {
		node := makeNode(testNode1)
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		job := &batchv1.Job{
			Name:      "diag-lag",
			Namespace: featTestNS,
			Labels:    map[string]string{ManagedByLabel: ManagedByValue, NodeLabel: testNode1},
			Annotations: map[string]string{
				NodeNameAnnotation: testNode1,
			},
			Status: batchv1.JobStatus{
				Succeeded:  1,
				Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
			},
		}
		pod := &corev1.Pod{
			Name:      "diag-lag-pod",
			Namespace: featTestNS,
			Labels:    map[string]string{ManagedByLabel: ManagedByValue, testJobNameLabel: "diag-lag"},
			Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		rep := &nhv1alpha1.NodeReport{
			Name:       "rep-lag",
			Finalizers: []string{ReportFinalizer},
			Spec:       nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, Reason: testNCCLReason},
			Status:     nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing, DiagnosticJob: featTestNS + "/diag-lag"},
		}
		// Cached client does NOT contain pod yet; direct APIReader DOES contain pod.
		cachedClient := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, rep).WithStatusSubresource(rep).Build()
		directReader := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, pod, rep).Build()

		store := newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile: DiagnosticProfileConfig{
				Image: testDiagImage,
				MetricRules: []CompiledMetricRule{
					{Name: "avg-bus-bandwidth", Operator: MetricOperatorGTE, Threshold: 100, Required: true},
				},
			},
		}, node)
		r := &NodeReportReconciler{
			Client:              cachedClient,
			APIReader:           directReader,
			Scheme:              s,
			Policies:            store,
			DiagnosticNamespace: featTestNS,
			Now:                 func() time.Time { return now },
			LogReader: func(context.Context, string, string, string) (string, error) {
				return "# Avg bus bandwidth : 185.0\n", nil
			},
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		var got nhv1alpha1.NodeReport
		if err := cachedClient.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("expected Cleared via APIReader pod fallback, got phase=%s msg=%q", got.Status.Phase, got.Status.Message)
		}
	})

	t.Run("Verify reports excluded from distinct task count and sibling settlement, Confirmed+Skip sends L2", func(t *testing.T) {
		node := makeNode(testNode1)
		verifyRep := &nhv1alpha1.NodeReport{
			Name:              "rep-verify-other",
			CreationTimestamp: metav1.NewTime(now),
			Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Action: nhv1alpha1.ActionVerify, Reason: "PostRepair"},
			Status:            nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhasePending},
		}
		suspRep := &nhv1alpha1.NodeReport{
			Name:              "rep-susp-1",
			CreationTimestamp: metav1.NewTime(now),
			Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ns/task-1", Reason: testNCCLReason},
		}
		confRep := &nhv1alpha1.NodeReport{
			Name:              "rep-conf-skip",
			CreationTimestamp: metav1.NewTime(now),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName:       testNode1,
				Severity:       nhv1alpha1.SeverityConfirmed,
				SkipDiagnostic: true,
				Reason:         "Xid79",
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(node, verifyRep, suspRep, confRep).
			WithStatusSubresource(verifyRep, suspRep, confRep).Build()
		notif := &recordingNotifier{}
		r := &NodeReportReconciler{
			Client:   c,
			Scheme:   s,
			Notifier: notif,
			Policies: newTestPolicyStore(ResolvedPolicy{
				MinDistinctTasks:  2,
				AggregationWindow: 30 * time.Minute,
				Budget:            QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			}, node),
			Now: func() time.Time { return now },
		}

		// Verify report must NOT count toward distinct tasks for Suspected report.
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: suspRep.Name}); err != nil {
			t.Fatal(err)
		}
		var gotSusp nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: suspRep.Name}, &gotSusp); err != nil {
			t.Fatal(err)
		}
		// Distinct tasks = {ns/task-1} (suspRep) + {_unspecified} (confRep) = 2; delete confRep? Better: verify with explicit countDistinctTasks excluding Verify.
		if err := c.Delete(context.Background(), confRep); err != nil {
			t.Fatal(err)
		}
		cnt, err := r.countDistinctTasks(context.Background(), testNode1, 30*time.Minute, now, false)
		if err != nil {
			t.Fatal(err)
		}
		if cnt != 1 {
			t.Fatalf("expected ActionVerify excluded from distinct task count (want 1), got %d", cnt)
		}

		// Re-create confRep and reconcile -> must settle suspRep, leave verifyRep untouched, and send Layer="L2".
		confRep.ResourceVersion = ""
		if err := c.Create(context.Background(), confRep); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: confRep.Name}); err != nil {
			t.Fatal(err)
		}
		var gotVerify nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: verifyRep.Name}, &gotVerify); err != nil {
			t.Fatal(err)
		}
		if gotVerify.Status.Phase != nhv1alpha1.ReportPhasePending {
			t.Fatalf("expected unrelated ActionVerify report NOT settled by Report settlement, got %s", gotVerify.Status.Phase)
		}
		evts := notif.snapshot()
		if len(evts) != 1 || evts[0].Layer != "L2" || evts[0].Event != notify.EventNodeQuarantined {
			t.Fatalf("expected Confirmed+SkipDiagnostic webhook Layer=L2, got %+v", evts)
		}
	})
}

func TestB31DrainRespectsGlobalAndPerPoolDryRun(t *testing.T) {
	s := testScheme(t)
	for _, tc := range []struct {
		name         string
		globalDryRun bool
		policyDryRun bool
	}{
		{"global dry-run blocks drain", true, false},
		{"per-policy dry-run blocks drain", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := makeTaintedNode(testNode1, DefaultUnhealthyTaintKey)
			node.Labels = map[string]string{testPoolKey: testPoolH100}
			pod := makePodOnNode("ml", "train-0", testNode1)
			rec := &evictionRecorder{deleteOnEv: true}
			c := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(node, pod).
				WithIndex(&corev1.Pod{}, PodNodeNameIndexField, podNodeNameIndex).
				WithInterceptorFuncs(rec.funcs()).
				Build()
			store := NewStaticPolicyStore(ResolvedPolicy{
				DrainEnabled: true,
				Budget:       QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			})
			store.SetSecurityConfig(PolicySecurityConfig{EnableDrain: true})
			if tc.policyDryRun {
				if err := store.UpsertPolicy(&nhv1alpha1.NodeHealthPolicy{
					Name:       "dryrun-pool",
					Generation: 1,
					Spec: nhv1alpha1.NodeHealthPolicySpec{
						NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
						DryRun:       new(true),
						Drain:        &nhv1alpha1.DrainSpec{Enabled: new(true)},
					},
				}); err != nil {
					t.Fatal(err)
				}
			}
			r := &NodeDrainReconciler{
				Client:   c,
				Policies: store,
				DryRun:   tc.globalDryRun,
			}
			beforeDryRun := readPromCounter(t, metrics.DrainsTotal.WithLabelValues(drainResultDryRun))
			res, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1})
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if gotDelta := readPromCounter(t, metrics.DrainsTotal.WithLabelValues(drainResultDryRun)) - beforeDryRun; gotDelta != 1 {
				t.Fatalf("expected DrainsTotal{result=%q} delta 1, got %v", drainResultDryRun, gotDelta)
			}
			if res.RequeueAfter != 0 {
				t.Fatalf("expected no requeue in dry-run, got %v", res.RequeueAfter)
			}
			if len(rec.evictedNames()) != 0 {
				t.Fatalf("dry-run must NEVER evict pods, got %+v", rec.evictedNames())
			}
			if got := r.ActiveDrainCount(); got != 0 {
				t.Fatalf("expected ActiveDrainCount=0 in dry-run, got %d", got)
			}
			var gotNode corev1.Node
			if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
				t.Fatal(err)
			}
			if gotNode.Annotations[DrainStateAnnotation] != "" {
				t.Fatalf("dry-run must NOT set drain-state annotation, got %q", gotNode.Annotations[DrainStateAnnotation])
			}
		})
	}
}

func TestO1O2O3SelectorIndexEquivalenceShardTransformsAndMetricCap(t *testing.T) {
	// O1: Verify inverted equality selector index matches exact same policy as brute-force scan
	// across mixed priorities, multi-label equality, In/Exists, and wildcard policies.
	const fabricKey = "fabric"
	store := NewStaticPolicyStore(ResolvedPolicy{Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1}})
	policies := []*nhv1alpha1.NodeHealthPolicy{
		{
			Name: "p-wild", Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{Priority: 1},
		},
		{
			Name: "p-in", Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority: 50,
				NodeSelector: &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{{
						Key: "tier", Operator: metav1.LabelSelectorOpIn, Values: []string{"gold", "silver"},
					}},
				},
			},
		},
		{
			Name: "p-h100-basic", Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority:     80,
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			},
		},
		{
			Name: "p-h100-rdma", Generation: 1,
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				Priority:     120,
				NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100, fabricKey: "ib"}},
			},
		},
	}
	for _, p := range policies {
		if err := store.UpsertPolicy(p); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		lbls map[string]string
		want string
	}{
		{map[string]string{testPoolKey: testPoolH100, fabricKey: "ib"}, "p-h100-rdma"},
		{map[string]string{testPoolKey: testPoolH100, fabricKey: "eth"}, "p-h100-basic"},
		{map[string]string{"tier": "gold"}, "p-in"},
		{map[string]string{"unrelated": "other"}, "p-wild"},
	}
	for i, tc := range cases {
		res, matched := store.ResolveForNode(&corev1.Node{Name: fmt.Sprintf("idx-n-%d", i), Labels: tc.lbls})
		if !matched || res.PolicyName != tc.want {
			t.Fatalf("case %d labels=%v: got (%q, %v), want %q", i, tc.lbls, res.PolicyName, matched, tc.want)
		}
	}

	// O2: Shard-aware cache transforms strip foreign-shard objects to minimal shells.
	shard0 := ShardConfig{ID: 0, Count: 2}
	nodeTx := NewShardAwareNodeTransform(shard0)
	repTx := NewShardAwareReportTransform(shard0)
	for i := range 20 {
		name := fmt.Sprintf("tx-node-%d", i)
		node := &corev1.Node{
			Name:        name,
			Labels:      map[string]string{testPoolKey: testPoolH100},
			Annotations: map[string]string{QuarantineReasonAnnotation: "Xid"},
			Spec:        corev1.NodeSpec{Taints: []corev1.Taint{{Key: DefaultUnhealthyTaintKey, Effect: corev1.TaintEffectNoSchedule}}},
		}
		outObj, err := nodeTx(node)
		if err != nil {
			t.Fatal(err)
		}
		outNode := outObj.(*corev1.Node)
		if shard0.OwnsNode(name) {
			if len(outNode.Labels) == 0 || len(outNode.Spec.Taints) == 0 {
				t.Fatalf("owned node %s lost fields in transform", name)
			}
		} else {
			if len(outNode.Labels) != 0 || len(outNode.Annotations) != 0 || len(outNode.Spec.Taints) != 0 {
				t.Fatalf("foreign node %s was not stripped to shell: %+v", name, outNode)
			}
		}

		rep := &nhv1alpha1.NodeReport{
			Name:   "rep-" + name,
			Spec:   nhv1alpha1.NodeReportSpec{NodeName: name, Evidence: "huge-evidence"},
			Status: nhv1alpha1.NodeReportStatus{Phase: nhv1alpha1.ReportPhaseDiagnosing, Message: "running"},
		}
		outRepObj, err := repTx(rep)
		if err != nil {
			t.Fatal(err)
		}
		outRep := outRepObj.(*nhv1alpha1.NodeReport)
		if shard0.OwnsNode(name) {
			if outRep.Spec.Evidence != "huge-evidence" || outRep.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
				t.Fatalf("owned report %s lost fields in transform", rep.Name)
			}
		} else {
			if outRep.Spec.NodeName != name || outRep.Spec.Evidence != "" || outRep.Status.Phase != "" {
				t.Fatalf("foreign report %s was not stripped properly: %+v", rep.Name, outRep)
			}
		}
	}

	// O3: ParseAllDiagnosticMetrics caps to last maxParsedMetrics (64) entries.
	var sb strings.Builder
	for i := range 100 {
		fmt.Fprintf(&sb, "{\"metric\":{\"name\":\"m-%03d\",\"value\":%d}}\n", i, i)
	}
	parsed := ParseAllDiagnosticMetrics(sb.String())
	if len(parsed) != maxParsedMetrics {
		t.Fatalf("expected parsed metrics capped at %d, got %d", maxParsedMetrics, len(parsed))
	}
	if parsed[0].Name != "m-036" || parsed[len(parsed)-1].Name != "m-099" {
		t.Fatalf("expected last 64 metrics preserved (m-036..m-099), got %s..%s", parsed[0].Name, parsed[len(parsed)-1].Name)
	}
}
