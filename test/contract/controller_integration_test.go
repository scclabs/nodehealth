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
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
)

var envCfg *rest.Config

func waitUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestControllerFullLifecycleAgainstRealAPIServer(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}

	const diagNS = "nodehealth-it-diag"
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create diagnostic namespace.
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

	condRules, err := nodehealth.ParseConditionRules([]string{"GPUXidError=True"})
	if err != nil {
		t.Fatal(err)
	}
	poolSel := labels.SelectorFromSet(labels.Set{"it-suite": "v3"})
	poolTracker := nodehealth.NewPoolTracker(poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 1)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		UnhealthyConditions: condRules,
		DrainEnabled:        true,
		DrainTimeout:        2 * time.Minute,
		DrainSkipNamespaces: []string{"kube-system"},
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
			MetricRules: []nodehealth.CompiledMetricRule{
				{Name: "avg-bus-bandwidth", Operator: nodehealth.MetricOperatorGTE, Threshold: 200, Required: true},
				{Name: "ecc-uncorrected", Operator: nodehealth.MetricOperatorEQ, Threshold: 0, Required: true},
			},
		},
	}, poolTracker)
	policyStore.SetSecurityConfig(nodehealth.PolicySecurityConfig{EnableDrain: true})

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
		Client:           mgr.GetClient(),
		Policies:         policyStore,
		EnableAutoVerify: true,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
		ReportTTL:           time.Second,
		LogReader: func(context.Context, string, string, string) (string, error) {
			return strings.Join([]string{
				`{"metric":{"name":"ecc-uncorrected","value":0,"unit":"count"}}`,
				`# Avg bus bandwidth    : 245.5`,
			}, "\n"), nil
		},
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeHealthPolicyReconciler{
		Client:                mgr.GetClient(),
		Policies:              policyStore,
		StatusRefreshInterval: time.Second,
	}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeDrainReconciler{
		Client:    mgr.GetClient(),
		PodReader: mgr.GetAPIReader(),
		Policies:  policyStore,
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

	// Create 4 real nodes in the managed pool and a dedicated high-priority NodeHealthPolicy.
	itPolicy := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "it-v3-policy"},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            1000,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"it-suite": "v3"}},
			UnhealthyConditions: []string{"GPUXidError=True"},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(2)),
			},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:        new(true),
				Timeout:        &metav1.Duration{Duration: 2 * time.Minute},
				SkipNamespaces: []string{"kube-system"},
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
				Window:           &metav1.Duration{Duration: 30 * time.Minute},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "nccl-v3",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:         "nccl-v3",
					Image:        "busybox:1.36",
					TmpSizeLimit: "256Mi",
					Env:          map[string]string{"NCCL_DEBUG": "INFO"},
					MetricRules: []nhv1alpha1.MetricRule{
						{Name: "avg-bus-bandwidth", Operator: "gte", Threshold: "200"},
						{Name: "ecc-uncorrected", Operator: "eq", Threshold: "0"},
					},
				}},
			},
		},
	}
	if err := k8sClient.Create(runCtx, itPolicy); err != nil {
		t.Fatalf("create integration policy: %v", err)
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(context.Background(), itPolicy)
	})

	for _, name := range []string{"it-node-1", "it-node-2", "it-node-3", "it-node-4"} {
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{"it-suite": "v3", nodehealth.HostnameLabel: name},
			},
		}
		if err := k8sClient.Create(runCtx, n); err != nil {
			t.Fatalf("create node %s: %v", name, err)
		}
	}

	// Wait until NodeHealthPolicyReconciler populates status for all 4 pool nodes.
	waitUntil(t, 10*time.Second, "it-v3-policy Ready status with 4 pool nodes", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: itPolicy.Name}, &cur); err != nil {
			return false
		}
		return cur.Status.PoolNodes == 4 && cur.Status.BudgetLimit == 2
	})

	// 1) L1 quarantine + Safe Drain (skipping controller-owned diagnostic pod).
	var n1 corev1.Node
	if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "it-node-1"}, &n1); err != nil {
		t.Fatal(err)
	}
	n1.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		{Type: "GPUXidError", Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
	}
	if err := k8sClient.Status().Update(runCtx, &n1); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "it-node-1 L1 quarantine and drain completion", func() bool {
		var cur corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "it-node-1"}, &cur); err != nil {
			return false
		}
		return nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			cur.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDrained
	})

	// 2) Concurrent Suspected reports on it-node-2 -> strictly 1 diagnostic Job (B8),
	//    verifying /tmp mount and multi-metric rules clearing + TTL GC.
	repA := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "it-rep-a"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "it-node-2",
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/task-a",
			Reason:   "NCCLTimeout",
		},
	}
	repB := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "it-rep-b"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "it-node-2",
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/task-b",
			Reason:   "NCCLTimeout",
		},
	}
	if err := k8sClient.Create(runCtx, repA); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Create(runCtx, repB); err != nil {
		t.Fatal(err)
	}

	var diagJob batchv1.Job
	waitUntil(t, 10*time.Second, "single deduplicated diagnostic Job on it-node-2", func() bool {
		var jobs batchv1.JobList
		if err := k8sClient.List(runCtx, &jobs, client.InNamespace(diagNS), client.MatchingLabels{
			nodehealth.NodeLabel: "it-node-2",
		}); err != nil {
			return false
		}
		if len(jobs.Items) == 1 {
			diagJob = jobs.Items[0]
			return true
		}
		return false
	})

	// Confirm /tmp EmptyDir volume is mounted on the real Job created in apiserver.
	var foundTmp bool
	for _, v := range diagJob.Spec.Template.Spec.Volumes {
		if v.Name == "tmp" && v.EmptyDir != nil {
			foundTmp = true
		}
	}
	if !foundTmp {
		t.Fatalf("expected /tmp volume on diagnostic Job, got %+v", diagJob.Spec.Template.Spec.Volumes)
	}

	// Simulate diagnostic Pod and Job completion -> multi-metric rules pass -> Cleared + TTL GC!
	diagPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      diagJob.Name + "-pod",
			Namespace: diagNS,
			Labels: map[string]string{
				nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
				"job-name":                diagJob.Name,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "diagnostic", Image: "busybox:1.36"}},
		},
	}
	if err := k8sClient.Create(runCtx, diagPod); err != nil {
		t.Fatal(err)
	}
	diagPod.Status.Phase = corev1.PodSucceeded
	if err := k8sClient.Status().Update(runCtx, diagPod); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(runCtx, types.NamespacedName{Namespace: diagNS, Name: diagJob.Name}, &diagJob); err != nil {
		t.Fatal(err)
	}
	diagJob.Status.Succeeded = 1
	nowTime := metav1.Now()
	diagJob.Status.StartTime = &nowTime
	diagJob.Status.CompletionTime = &nowTime
	diagJob.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
	}
	if err := k8sClient.Status().Update(runCtx, &diagJob); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 10*time.Second, "it-node-2 suspected taint cleared and reports GC'd", func() bool {
		var n2 corev1.Node
		if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "it-node-2"}, &n2); err != nil {
			return false
		}
		if nodehealth.HasTaint(&n2, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var ra nhv1alpha1.NodeReport
		errA := k8sClient.Get(runCtx, types.NamespacedName{Name: "it-rep-a"}, &ra)
		var rb nhv1alpha1.NodeReport
		errB := k8sClient.Get(runCtx, types.NamespacedName{Name: "it-rep-b"}, &rb)
		return apierrors.IsNotFound(errA) && apierrors.IsNotFound(errB)
	})

	// Confirm strictly 1 Job was ever created for it-node-2.
	var finalJobs batchv1.JobList
	if err := k8sClient.List(runCtx, &finalJobs, client.InNamespace(diagNS), client.MatchingLabels{
		nodehealth.NodeLabel: "it-node-2",
	}); err != nil {
		t.Fatal(err)
	}
	if len(finalJobs.Items) != 1 {
		t.Fatalf("expected strictly 1 diagnostic Job created for concurrent reports, got %d", len(finalJobs.Items))
	}

	// 3) Onboarding auto-verify on it-node-3.
	var n3 corev1.Node
	if err := k8sClient.Get(runCtx, types.NamespacedName{Name: "it-node-3"}, &n3); err != nil {
		t.Fatal(err)
	}
	n3Orig := n3.DeepCopy()
	nodehealth.EnsureTaint(&n3, nodehealth.DefaultUnhealthyTaintKey, nodehealth.TaintValueTrue)
	if n3.Annotations == nil {
		n3.Annotations = map[string]string{}
	}
	n3.Annotations[nodehealth.AutoVerifyAnnotation] = "true"
	if err := k8sClient.Patch(runCtx, &n3, client.MergeFrom(n3Orig)); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "onboarding Verify NodeReport created for it-node-3", func() bool {
		var rep nhv1alpha1.NodeReport
		err := k8sClient.Get(runCtx, types.NamespacedName{Name: nodehealth.AutoVerifyReportName("it-node-3")}, &rep)
		return err == nil && rep.Spec.Action == nhv1alpha1.ActionVerify && controllerutil.ContainsFinalizer(&rep, nodehealth.ReportFinalizer)
	})
}
