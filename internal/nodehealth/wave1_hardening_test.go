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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
)

func TestB13OptimisticLockPreventsSilentTaintOverwrite(t *testing.T) {
	s := testScheme(t)
	node := makeNode(testNode1)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).Build()

	var stale corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &stale); err != nil {
		t.Fatal(err)
	}

	// Simulate another controller concurrently adding a taint to the same Node.
	concurrent := stale.DeepCopy()
	EnsureTaint(concurrent, "external.example.com/maintenance", TaintValueTrue)
	if err := c.Update(context.Background(), concurrent); err != nil {
		t.Fatal(err)
	}

	orig := stale.DeepCopy()
	EnsureTaint(&stale, DefaultUnhealthyTaintKey, TaintValueTrue)
	err := patchNodeOptimistic(context.Background(), c, orig, &stale)
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected Conflict from optimistic lock patch on stale Node, got %v", err)
	}

	// Verify the concurrent external taint was preserved.
	var latest corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &latest); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&latest, "external.example.com/maintenance") {
		t.Fatal("expected concurrent external taint to remain intact")
	}
}

func TestB14HandleDeletionValidatesJobOwnershipAndSharedSibling(t *testing.T) {
	s := testScheme(t)
	now := metav1.NewTime(time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC))

	t.Run("refuses to delete unmanaged or cross-node Job", func(t *testing.T) {
		node := makeNode(testNode1)
		unmanagedJob := &batchv1.Job{
			Name:      "victim-job",
			Namespace: featTestNS,
			Labels:    map[string]string{"app": "external"},
		}
		rep := &nhv1alpha1.NodeReport{
			Name:              "rep-del-1",
			Finalizers:        []string{ReportFinalizer},
			DeletionTimestamp: &now,
			Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/victim-job",
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, unmanagedJob, rep).WithStatusSubresource(rep).Build()
		r := &NodeReportReconciler{
			Client:              c,
			APIReader:           c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies:            newTestPolicyStore(ResolvedPolicy{}, node),
		}
		if err := r.handleDeletion(context.Background(), rep); err != nil {
			t.Fatalf("handleDeletion: %v", err)
		}
		var stillThere batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: featTestNS, Name: "victim-job"}, &stillThere); err != nil {
			t.Fatalf("expected unmanaged Job NOT to be deleted, got: %v", err)
		}
	})

	t.Run("preserves shared diagnostic Job when another active report is bound", func(t *testing.T) {
		node := makeNode(testNode1)
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		sharedJob := &batchv1.Job{
			Name:      "diag-shared",
			Namespace: featTestNS,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				NodeLabel:      SafeLabelValue(testNode1),
			},
			Annotations: map[string]string{NodeNameAnnotation: testNode1},
		}
		deletingRep := &nhv1alpha1.NodeReport{
			Name:              "rep-del-shared-1",
			Finalizers:        []string{ReportFinalizer},
			DeletionTimestamp: &now,
			Spec:              nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/diag-shared",
			},
		}
		activeSibling := &nhv1alpha1.NodeReport{
			Name:       "rep-del-shared-2",
			Finalizers: []string{ReportFinalizer},
			Spec:       nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhasePending,
				DiagnosticJob: featTestNS + "/diag-shared",
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).
			WithObjects(node, sharedJob, deletingRep, activeSibling).
			WithStatusSubresource(deletingRep, activeSibling).Build()
		r := &NodeReportReconciler{
			Client:              c,
			APIReader:           c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies:            newTestPolicyStore(ResolvedPolicy{}, node),
		}
		if err := r.handleDeletion(context.Background(), deletingRep); err != nil {
			t.Fatalf("handleDeletion: %v", err)
		}
		var stillThere batchv1.Job
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: featTestNS, Name: "diag-shared"}, &stillThere); err != nil {
			t.Fatalf("expected shared Job preserved for active sibling, got: %v", err)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if !HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("expected suspected taint preserved while sibling report is still bound")
		}
	})
}

const (
	testGPUUnhealthyRule  = "GPUUnhealthy=True"
	testRoCEUnhealthyRule = "RoCELinkUnhealthy=True"
)

func TestB15MatchesUnhealthyConditionPicksLongestDuration(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	rules, err := ParseConditionRules([]string{testGPUUnhealthyRule, testRoCEUnhealthyRule})
	if err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{
		Name: testNode1,
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:               "GPUUnhealthy",
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now.Add(-5 * time.Second)),
				},
				{
					Type:               "RoCELinkUnhealthy",
					Status:             corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now.Add(-65 * time.Second)),
				},
			},
		},
	}

	rule, cond, ok := MatchesUnhealthyConditionWithDetail(node, rules)
	if !ok {
		t.Fatal("expected unhealthy condition match")
	}
	if rule.Type != "RoCELinkUnhealthy" {
		t.Fatalf("expected longest-duration condition RoCELinkUnhealthy, got %s (transition=%s)", rule.Type, cond.LastTransitionTime)
	}
}

func TestB16BlockedByBudgetNotExpiredAndInFlightJobPreserved(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	t.Run("BlockedByBudget exempt from AggregationExpired", func(t *testing.T) {
		node := makeNode(testNode1)
		rep := &nhv1alpha1.NodeReport{
			Name:              "rep-blocked",
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				Reason:   testNCCLReason,
				TaskRef:  "ns/task-1",
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase: nhv1alpha1.ReportPhaseBlockedByBudget,
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, rep).WithStatusSubresource(rep).Build()
		store := newTestPolicyStore(ResolvedPolicy{
			MinDistinctTasks:  2,
			AggregationWindow: 30 * time.Minute,
			Budget:            QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
			DefaultProfile:    DiagnosticProfileConfig{Image: testDiagImage},
		}, node)
		r := &NodeReportReconciler{
			Client:              c,
			APIReader:           c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies:            store,
			Now:                 func() time.Time { return now },
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		var got nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
			t.Fatalf("expected BlockedByBudget report to advance to Diagnosing when budget frees, got phase=%s msg=%q",
				got.Status.Phase, got.Status.Message)
		}
	})

	t.Run("in-flight Diagnosing Job finishes even if profile image cleared", func(t *testing.T) {
		node := makeNode(testNode1)
		EnsureTaint(node, DefaultSuspectedTaintKey, TaintValueTrue)
		job := &batchv1.Job{
			Name:      "diag-inflight",
			Namespace: featTestNS,
			Labels: map[string]string{
				ManagedByLabel: ManagedByValue,
				NodeLabel:      SafeLabelValue(testNode1),
			},
			Annotations: map[string]string{NodeNameAnnotation: testNode1},
			Status: batchv1.JobStatus{
				Succeeded: 1,
				Conditions: []batchv1.JobCondition{{
					Type:   batchv1.JobComplete,
					Status: corev1.ConditionTrue,
				}},
			},
		}
		rep := &nhv1alpha1.NodeReport{
			Name:       "rep-inflight",
			Finalizers: []string{ReportFinalizer},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: testNode1,
				Severity: nhv1alpha1.SeveritySuspected,
				Reason:   testNCCLReason,
			},
			Status: nhv1alpha1.NodeReportStatus{
				Phase:         nhv1alpha1.ReportPhaseDiagnosing,
				DiagnosticJob: featTestNS + "/diag-inflight",
			},
		}
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(node, job, rep).WithStatusSubresource(rep).Build()
		// Empty DefaultProfile.Image simulates a policy update clearing the image mid-diagnosis.
		store := newTestPolicyStore(ResolvedPolicy{
			Budget: QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		}, node)
		r := &NodeReportReconciler{
			Client:              c,
			APIReader:           c,
			Scheme:              s,
			DiagnosticNamespace: featTestNS,
			Policies:            store,
			Now:                 func() time.Time { return now },
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: rep.Name}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		var got nhv1alpha1.NodeReport
		if err := c.Get(context.Background(), types.NamespacedName{Name: rep.Name}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != nhv1alpha1.ReportPhaseCleared {
			t.Fatalf("expected in-flight Diagnosing report to settle as Cleared, got %s (%s)", got.Status.Phase, got.Status.Message)
		}
		var gotNode corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
			t.Fatal(err)
		}
		if HasTaint(&gotNode, DefaultSuspectedTaintKey) {
			t.Fatal("expected suspected taint cleared after in-flight diagnostic Job passed")
		}
	})
}

func TestB18DrainSlotReleaseOnErrorAndLeaseExpiry(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	node := makeNode(testNode1)
	EnsureTaint(node, DefaultUnhealthyTaintKey, TaintValueTrue)

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(node).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(_ context.Context, _ client.WithWatch, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
				return errors.New("injected transient patch error")
			},
		}).Build()

	store := newTestPolicyStore(ResolvedPolicy{
		DrainEnabled: true,
		Budget:       QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
	}, node)
	r := &NodeDrainReconciler{
		Client:              c,
		PodReader:           c,
		Policies:            store,
		MaxConcurrentDrains: 1,
		Now:                 func() time.Time { return now },
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err == nil {
		t.Fatal("expected error from injected patch failure")
	}
	// Slot must have been released so another node can immediately acquire it.
	if !r.acquireSlot(testNode2) {
		t.Fatal("expected drain slot to be released after pre-draining patch failure")
	}
	// Advance clock past drainSlotLease and verify stale slot expires automatically.
	now = now.Add(drainSlotLease + time.Second)
	if !r.acquireSlot(testNode3) {
		t.Fatal("expected expired drain slot to be reclaimed after drainSlotLease")
	}
}

func TestB19AndB20MixedPoolDefaultIsolationAndOwnerPruning(t *testing.T) {
	selDefault, err := labels.Parse("pool-tier=fallback")
	if err != nil {
		t.Fatal(err)
	}
	store := NewPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          1,
			PoolSelector:        selDefault,
		},
	}, nil)

	pol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "h100-policy",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     100,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{testPoolKey: testPoolH100}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(50)), MinAllowed: new(int32(1))},
		},
	}
	if err := store.UpsertPolicy(pol); err != nil {
		t.Fatal(err)
	}

	h1 := &corev1.Node{Name: "h1", Labels: map[string]string{testPoolKey: testPoolH100, "pool-tier": "fallback"}}
	EnsureTaint(h1, DefaultUnhealthyTaintKey, TaintValueTrue)
	fb1 := &corev1.Node{Name: "fb1", Labels: map[string]string{"pool-tier": "fallback"}}
	EnsureTaint(fb1, DefaultSuspectedTaintKey, TaintValueTrue)
	cpu1 := &corev1.Node{Name: "cpu1", Labels: map[string]string{testPoolKey: testPoolCPU}}
	EnsureTaint(cpu1, DefaultUnhealthyTaintKey, TaintValueTrue)

	store.UpdateNode(h1)
	store.UpdateNode(fb1)
	store.UpdateNode(cpu1)

	// h1 belongs exclusively to h100-policy; fb1 belongs exclusively to default; cpu1 is unmanaged.
	if got := store.defaultTracker.PoolSize(); got != 1 {
		t.Fatalf("expected defaultTracker PoolSize=1 (fb1 only, excluding h1 and cpu1), got %d", got)
	}
	total, limit := store.PoolCapacity()
	if total != 2 || limit != 2 {
		t.Fatalf("expected aggregate PoolCapacity=(2, 2), got (%d, %d)", total, limit)
	}
	unhealthy, suspected := store.QuarantinedNodeCounts()
	if unhealthy != 1 || suspected != 1 {
		t.Fatalf("expected aggregate QuarantinedNodeCounts=(1, 1), got (%d, %d)", unhealthy, suspected)
	}
	snaps := store.PoolSnapshots()
	if len(snaps) != 2 {
		t.Fatalf("expected 2 pool snapshots (h100-policy + default), got %+v", snaps)
	}

	// B20: ReindexNodes prunes stale nodeOwners entries for deleted nodes.
	store.ReindexNodes([]corev1.Node{*h1, *fb1})
	if _, exists := store.nodeOwners.Load("cpu1"); exists {
		t.Fatal("expected deleted node cpu1 pruned from nodeOwners after ReindexNodes")
	}

	// Deleting the last policy marks reindex needed and returns h1 to defaultTracker.
	store.DeletePolicy("h100-policy")
	if !store.NeedsReindex() {
		t.Fatal("expected NeedsReindex=true after deleting last policy")
	}
	store.ReindexNodes([]corev1.Node{*h1, *fb1})
	if got := store.defaultTracker.PoolSize(); got != 2 {
		t.Fatalf("expected defaultTracker PoolSize=2 after deleting last policy, got %d", got)
	}
}

func TestS2AndS3DiagnosticPodHardeningAndResourceCeilings(t *testing.T) {
	uid := int64(1000)
	store := NewStaticPolicyStore(ResolvedPolicy{
		Budget: QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		DefaultProfile: DiagnosticProfileConfig{
			CPULimit:     "2",
			MemoryLimit:  testMemLimit2Gi,
			TmpSizeLimit: DefaultTmpSizeLimit,
			RunAsNonRoot: true,
			RunAsUser:    &uid,
		},
	})
	store.SetSecurityConfig(PolicySecurityConfig{
		MaxCPULimit:         "8",
		MaxMemoryLimit:      "16Gi",
		MaxTmpSizeLimit:     "1Gi",
		MaxShmSize:          "8Gi",
		RequireRunAsNonRoot: true,
	})

	rejectCases := []struct {
		name string
		prof nhv1alpha1.DiagnosticProfile
	}{
		{
			name: "rejects cpuLimit=0 bypass",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, CPULimit: "0"},
		},
		{
			name: "rejects memoryLimit=0 bypass",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, MemoryLimit: "0"},
		},
		{
			name: "rejects cpuLimit above ceiling",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, CPULimit: "16"},
		},
		{
			name: "rejects memoryLimit above ceiling",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, MemoryLimit: "32Gi"},
		},
		{
			name: "rejects shmSize above ceiling",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, ShmSize: "64Gi"},
		},
		{
			name: "rejects tmpSizeLimit above ceiling",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, TmpSizeLimit: "10Gi"},
		},
		{
			name: "rejects extraResources.memory bypass",
			prof: nhv1alpha1.DiagnosticProfile{
				Name:           "p",
				Image:          testDiagImage,
				ExtraResources: map[string]string{"memory": "64Gi"},
			},
		},
		{
			name: "rejects runAsNonRoot=false under global requirement",
			prof: nhv1alpha1.DiagnosticProfile{Name: "p", Image: testDiagImage, RunAsNonRoot: new(false)},
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			pol := &nhv1alpha1.NodeHealthPolicy{
				Name:       "bad-ceiling-pol",
				Generation: 1,
				Spec: nhv1alpha1.NodeHealthPolicySpec{
					Diagnostics: &nhv1alpha1.DiagnosticsSpec{Profiles: []nhv1alpha1.DiagnosticProfile{tc.prof}},
				},
			}
			err := store.UpsertPolicy(pol)
			if err == nil {
				t.Fatalf("expected SecurityPolicyError for %s, got nil", tc.name)
			}
			if _, ok := errors.AsType[*SecurityPolicyError](err); !ok {
				t.Fatalf("expected *SecurityPolicyError, got %T: %v", err, err)
			}
		})
	}

	// Valid profile within ceilings (including tmpSizeLimit="0" which disables /tmp).
	goodPol := &nhv1alpha1.NodeHealthPolicy{
		Name:       "good-ceiling-pol",
		Generation: 1,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "safe",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:         "safe",
					Image:        testDiagImage,
					CPULimit:     "4",
					MemoryLimit:  "8Gi",
					TmpSizeLimit: "0",
					ShmSize:      "4Gi",
				}},
			},
		},
	}
	if err := store.UpsertPolicy(goodPol); err != nil {
		t.Fatalf("expected valid policy within ceilings, got: %v", err)
	}
	node := makeNode(testNode1)
	eff, _ := store.ResolveForNode(node)
	prof := eff.SelectDiagnosticProfile("")
	r := &NodeReportReconciler{Policies: store, DiagnosticNamespace: featTestNS}
	job := r.buildDiagnosticJob(&nhv1alpha1.NodeReport{
		Name: "rep-sec",
		Spec: nhv1alpha1.NodeReportSpec{NodeName: testNode1, Reason: testNCCLReason},
	}, featTestNS, "diag-sec", prof)

	ps := job.Spec.Template.Spec
	if ps.EnableServiceLinks == nil || *ps.EnableServiceLinks {
		t.Fatalf("expected EnableServiceLinks=false, got %v", ps.EnableServiceLinks)
	}
	if ps.ShareProcessNamespace == nil || *ps.ShareProcessNamespace {
		t.Fatalf("expected ShareProcessNamespace=false, got %v", ps.ShareProcessNamespace)
	}
	if ps.SecurityContext == nil || ps.SecurityContext.RunAsNonRoot == nil || !*ps.SecurityContext.RunAsNonRoot {
		t.Fatalf("expected RunAsNonRoot=true inherited from controller ceiling, got %+v", ps.SecurityContext)
	}
	if ps.SecurityContext.RunAsUser == nil || *ps.SecurityContext.RunAsUser != 1000 {
		t.Fatalf("expected RunAsUser=1000, got %+v", ps.SecurityContext.RunAsUser)
	}
}
