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

func TestSlowNodeTieredConditionAndTrustedSourceIntegration(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}

	const diagNS = "nodehealth-it-slow"
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := k8sClient.Create(runCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: diagNS}}); err != nil && !apierrors.IsAlreadyExists(err) {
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
				&corev1.Pod{}:  {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel, Transform: nodehealth.TransformPodForCache},
				&batchv1.Job{}: {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
			},
		},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	poolSel := labels.SelectorFromSet(labels.Set{"it-suite": "slow-node"})
	poolTracker := nodehealth.NewPoolTracker(poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 1)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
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
		Client:            mgr.GetClient(),
		Policies:          policyStore,
		SuspectedTaintKey: nodehealth.DefaultSuspectedTaintKey,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
		LogReader: func(context.Context, string, string, string) (string, error) {
			return `{"metric":{"name":"nvbandwidth-d2d-gbps","value":500,"unit":"GB/s"}}`, nil
		},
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

	slowPolicy := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "it-slow-node-policy"},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     1200,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"it-suite": "slow-node"}},
			ConditionRules: []nhv1alpha1.ConditionPolicyRule{
				{
					Type:            "GPUXidError",
					UnhealthyStatus: "True",
					Action:          nhv1alpha1.ConditionActionUnhealthy,
					HoldDuration:    &metav1.Duration{Duration: 0},
				},
				{
					Type:            "GPUThrottled",
					UnhealthyStatus: "True",
					Action:          nhv1alpha1.ConditionActionSuspected,
					HoldDuration:    &metav1.Duration{Duration: 0},
					ReportReason:    "GPUThrottled",
				},
			},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(1)),
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
				Window:           &metav1.Duration{Duration: 30 * time.Minute},
				TrustedSources:   []string{nodehealth.L1ConditionReportSource, nodehealth.StragglerDetectorReportSource},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "slow-verify",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:         "slow-verify",
					MatchReasons: []string{"GPUThrottled", "SlowNode"},
					Image:        "busybox:1.36",
					TmpSizeLimit: "256Mi",
				}},
			},
		},
	}
	if err := k8sClient.Create(runCtx, slowPolicy); err != nil {
		t.Fatalf("create slow-node policy: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), slowPolicy) })

	for _, name := range []string{"slow-node-1", "slow-node-2"} {
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{"it-suite": "slow-node", nodehealth.HostnameLabel: name},
			},
		}
		if err := k8sClient.Create(runCtx, n); err != nil {
			t.Fatalf("create node %s: %v", name, err)
		}
		nodeCopy := n.DeepCopy()
		t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), nodeCopy) })
	}

	// Wait until policyStore compiles and tracks our 2 nodes.
	waitUntil(t, 10*time.Second, "policyStore tracks slow-node pool", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "slow-node-1"}, &n); err != nil {
			return false
		}
		eff, ok := policyStore.ResolveForNode(&n)
		return ok && eff.PolicyName == slowPolicy.Name
	})

	// 1) Set GPUThrottled=True -> L1 creates trusted Suspected NodeReport -> L2 bypasses
	//    minDistinctTasks=2, taints node-suspected (NOT node-unhealthy), and launches diagnostic Job!
	var n1 corev1.Node
	if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "slow-node-1"}, &n1); err != nil {
		t.Fatal(err)
	}
	n1.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		{Type: "GPUThrottled", Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
	}
	if err := k8sClient.Status().Update(runCtx, &n1); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 10*time.Second, "slow-node-1 suspected taint and diagnostic Job via trusted L1 report", func() bool {
		var cur corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "slow-node-1"}, &cur); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) ||
			nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) {
			return false
		}
		var jobs batchv1.JobList
		if err := k8sClient.List(runCtx, &jobs, client.InNamespace(diagNS), client.MatchingLabels{
			nodehealth.NodeLabel: "slow-node-1",
		}); err != nil {
			return false
		}
		return len(jobs.Items) == 1
	})

	// 2) Add hard fault GPUXidError=True -> L1 immediately escalates to node-unhealthy!
	if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "slow-node-1"}, &n1); err != nil {
		t.Fatal(err)
	}
	n1.Status.Conditions = append(n1.Status.Conditions, corev1.NodeCondition{
		Type: "GPUXidError", Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
	})
	if err := k8sClient.Status().Update(runCtx, &n1); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 10*time.Second, "slow-node-1 escalates to unhealthy on hard fault", func() bool {
		var cur corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "slow-node-1"}, &cur); err != nil {
			return false
		}
		return nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})
}
