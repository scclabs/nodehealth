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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

func TestSuspectedSubBudgetReservesL1HeadroomAgainstRealAPIServer(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}

	const (
		diagNS    = "nodehealth-it-susbudget"
		poolLabel = "susbudget-it"
		polName   = "it-suspected-subbudget-policy"
	)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := k8sClient.Create(runCtx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: diagNS},
	}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create diagnostic namespace: %v", err)
	}

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(batchv1.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))

	diagSel := labels.SelectorFromSet(labels.Set{nodehealth.ManagedByLabel: nodehealth.ManagedByValue})
	mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
		Scheme:                 s,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller: ctrlconfig.Controller{
			SkipNameValidation: new(true),
		},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: nodehealth.TransformNodeForCache},
				&corev1.Pod{}: {
					Namespaces: map[string]cache.Config{diagNS: {}},
					Label:      diagSel,
					Transform:  nodehealth.TransformPodForCache,
				},
				&batchv1.Job{}: {
					Namespaces: map[string]cache.Config{diagNS: {}},
					Label:      diagSel,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	condRules, err := nodehealth.ParseConditionRules([]string{"GPUXidError=True"})
	if err != nil {
		t.Fatal(err)
	}
	poolSel := labels.SelectorFromSet(labels.Set{"it-suite": poolLabel})
	poolTracker := nodehealth.NewPoolTracker(
		poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 1)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		UnhealthyConditions: condRules,
		Budget: nodehealth.QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          1,
			PoolSelector:        poolSel,
			Tracker:             poolTracker,
		},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:        "busybox:1.36",
			TmpSizeLimit: nodehealth.DefaultTmpSizeLimit,
		},
	}, poolTracker)

	nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		t.Fatal(err)
	}
	polInf, err := mgr.GetCache().GetInformer(runCtx, &nhv1alpha1.NodeHealthPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := polInf.AddEventHandler(policyStore); err != nil {
		t.Fatal(err)
	}

	if err := (&nodehealth.NodeConditionReconciler{
		Client:   mgr.GetClient(),
		Policies: policyStore,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeHealthPolicyReconciler{
		Client:                mgr.GetClient(),
		Policies:              policyStore,
		StatusRefreshInterval: 500 * time.Millisecond,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}

	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgr.Start(runCtx) }()
	defer func() {
		cancel()
		if err := <-mgrDone; err != nil {
			t.Errorf("manager exited with error: %v", err)
		}
	}()
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		t.Fatal("cache failed to sync")
	}

	// 4-node pool: totalLimit=2 (50% of 4), suspectedLimit=1 (fixed 0% + min 1),
	// leaving 1 slot strictly reserved for L1 deterministic hardware faults.
	pol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: polName},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            1000,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"it-suite": poolLabel}},
			UnhealthyConditions: []string{"GPUXidError=True"},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(2)),
				MaxSuspectedPercent: new(int32(0)),
				MaxSuspectedMin:     new(int32(1)),
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
				Window:           &metav1.Duration{Duration: 30 * time.Minute},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "basic",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:  "basic",
					Image: "busybox:1.36",
				}},
			},
		},
	}
	if err := k8sClient.Create(runCtx, pol); err != nil {
		t.Fatalf("create policy: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), pol) })

	nodeNames := []string{"sb-node-1", "sb-node-2", "sb-node-3", "sb-node-4"}
	for _, name := range nodeNames {
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{"it-suite": poolLabel, nodehealth.HostnameLabel: name},
			},
		}
		if err := k8sClient.Create(runCtx, n); err != nil {
			t.Fatalf("create node %s: %v", name, err)
		}
		nodeCopy := n.DeepCopy()
		t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), nodeCopy) })
	}

	waitUntil(t, 10*time.Second, "policy status reflects 4 nodes, total=2, suspected=1", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: polName}, &cur); err != nil {
			return false
		}
		return cur.Status.PoolNodes == 4 && cur.Status.BudgetLimit == 2 && cur.Status.SuspectedBudgetLimit == 1
	})

	createSuspectedPair := func(prefix, nodeName string) {
		for _, task := range []string{"ml/task-a", "ml/task-b"} {
			rep := &nhv1alpha1.NodeReport{
				ObjectMeta: metav1.ObjectMeta{Name: prefix + "-" + strings.ReplaceAll(task, "/", "-")},
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: nodeName,
					Severity: nhv1alpha1.SeveritySuspected,
					TaskRef:  task,
					Reason:   reasonNCCLTimeout,
				},
			}
			if err := k8sClient.Create(runCtx, rep); err != nil {
				t.Fatalf("create report %s: %v", rep.Name, err)
			}
			repCopy := rep.DeepCopy()
			t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), repCopy) })
		}
	}

	// Step 1: sb-node-1 takes the single suspected slot -> suspected taint + Diagnosing.
	createSuspectedPair("sb-r1", "sb-node-1")
	waitUntil(t, 10*time.Second, "sb-node-1 quarantined with suspected taint", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "sb-node-1"}, &n); err != nil {
			return false
		}
		return nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey)
	})

	// Step 2: sb-node-2 submits 2 suspected reports -> blocked by suspected sub-cap (1/1).
	createSuspectedPair("sb-r2", "sb-node-2")
	waitUntil(t, 10*time.Second, "sb-node-2 report blocked by suspected sub-budget", func() bool {
		var rep nhv1alpha1.NodeReport
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "sb-r2-ml-task-b"}, &rep); err != nil {
			return false
		}
		return rep.Status.Phase == nhv1alpha1.ReportPhaseBlockedByBudget &&
			strings.Contains(rep.Status.Message, "suspected quarantine budget reached")
	})

	// Step 3: sb-node-3 hits L1 GPUXidError -> succeeds immediately via reserved slot!
	injectXid := func(nodeName string) {
		var n corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: nodeName}, &n); err != nil {
			t.Fatalf("get node %s: %v", nodeName, err)
		}
		orig := n.DeepCopy()
		n.Status.Conditions = []corev1.NodeCondition{{
			Type:               "GPUXidError",
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute)),
		}}
		if err := k8sClient.Status().Patch(runCtx, &n, client.MergeFrom(orig)); err != nil {
			t.Fatalf("patch status on %s: %v", nodeName, err)
		}
	}
	injectXid("sb-node-3")
	waitUntil(t, 10*time.Second, "sb-node-3 quarantined by L1 using reserved slot", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "sb-node-3"}, &n); err != nil {
			return false
		}
		return nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey)
	})

	// Verify policy status reports exact breakdown: quarantined=2, unhealthy=1, suspected=1.
	waitUntil(t, 10*time.Second, "policy status shows unhealthy=1 suspected=1 quarantined=2", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: polName}, &cur); err != nil {
			return false
		}
		return cur.Status.QuarantinedNodes == 2 && cur.Status.UnhealthyNodes == 1 && cur.Status.SuspectedNodes == 1
	})

	// Step 4: sb-node-4 hits L1 GPUXidError -> blocked because overall total budget (2/2) is full.
	injectXid("sb-node-4")
	time.Sleep(1500 * time.Millisecond)
	var n4 corev1.Node
	if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "sb-node-4"}, &n4); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&n4, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("sb-node-4 must remain untainted because overall total budget 2/2 is exhausted")
	}
}
