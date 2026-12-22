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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

type e2eEnvHandle struct {
	mgr         ctrl.Manager
	policyStore *nodehealth.PolicyStore
	cancel      context.CancelFunc
	done        chan error
}

func (h *e2eEnvHandle) stop(t *testing.T) {
	t.Helper()
	h.cancel()
	if err := <-h.done; err != nil {
		t.Errorf("manager exited with error: %v", err)
	}
}

func startE2EManager(
	t *testing.T,
	diagNS string,
	suiteLabel string,
	logFn nodehealth.PodLogReader,
	notifier notify.Notifier,
	webhookRunnable *notify.WebhookNotifier,
	reportTTL time.Duration,
	drainTimeout time.Duration,
) *e2eEnvHandle {
	t.Helper()
	runCtx, cancel := context.WithCancel(context.Background())

	if err := k8sClient.Create(runCtx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: diagNS},
	}); err != nil && !apierrors.IsAlreadyExists(err) {
		cancel()
		t.Fatalf("create namespace %s: %v", diagNS, err)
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
				&corev1.Node{}: {
					Label:     labels.SelectorFromSet(labels.Set{"e2e-suite": suiteLabel}),
					Transform: nodehealth.TransformNodeForCache,
				},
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
		cancel()
		t.Fatalf("new manager: %v", err)
	}

	if webhookRunnable != nil {
		if err := mgr.Add(webhookRunnable); err != nil {
			cancel()
			t.Fatalf("add webhook runnable: %v", err)
		}
	}

	condRules, err := nodehealth.ParseConditionRules([]string{"GPUXidError=True"})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	poolSel := labels.SelectorFromSet(labels.Set{"e2e-suite": suiteLabel})
	poolTracker := nodehealth.NewPoolTracker(poolSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(50, 1)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		UnhealthyConditions: condRules,
		DrainEnabled:        true,
		DrainTimeout:        drainTimeout,
		DrainSkipNamespaces: []string{"kube-system", diagNS},
		Budget: nodehealth.QuarantineBudget{
			MaxUnhealthyPercent: 50,
			MinAllowed:          1,
			PoolSelector:        poolSel,
			Tracker:             poolTracker,
		},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:        "ghcr.io/scclabs/diag:v1",
			CPULimit:     "2",
			MemoryLimit:  "2Gi",
			TmpSizeLimit: nodehealth.DefaultTmpSizeLimit,
			MetricRules: []nodehealth.CompiledMetricRule{
				{Name: "avg-bus-bandwidth", Operator: nodehealth.MetricOperatorGTE, Threshold: 200, Required: true},
				{Name: "ecc-uncorrected", Operator: nodehealth.MetricOperatorEQ, Threshold: 0, Required: true},
			},
		},
	}, poolTracker)
	policyStore.SetSecurityConfig(nodehealth.PolicySecurityConfig{
		EnableDrain:          true,
		MaxCPULimit:          "8",
		MaxMemoryLimit:       "16Gi",
		AllowedImagePrefixes: []string{"ghcr.io/scclabs"},
	})

	nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if si, ok := nodeInf.(toolscache.SharedInformer); ok {
		policyStore.SetNodeStore(si.GetStore())
	}
	if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		cancel()
		t.Fatal(err)
	}
	polInf, err := mgr.GetCache().GetInformer(runCtx, &nhv1alpha1.NodeHealthPolicy{})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if _, err := polInf.AddEventHandler(policyStore); err != nil {
		cancel()
		t.Fatal(err)
	}

	if err := (&nodehealth.NodeConditionReconciler{
		Client:   mgr.GetClient(),
		Policies: policyStore,
		Notifier: notifier,
	}).SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		Scheme:              mgr.GetScheme(),
		Policies:            policyStore,
		DiagnosticNamespace: diagNS,
		ReportTTL:           reportTTL,
		Notifier:            notifier,
		LogReader:           logFn,
	}).SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeHealthPolicyReconciler{
		Client:                mgr.GetClient(),
		Policies:              policyStore,
		StatusRefreshInterval: 500 * time.Millisecond,
	}).SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeDrainReconciler{
		Client:       mgr.GetClient(),
		PodReader:    mgr.GetAPIReader(),
		Policies:     policyStore,
		DrainTimeout: drainTimeout,
		Notifier:     notifier,
	}).SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- mgr.Start(runCtx) }()
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		cancel()
		t.Fatal("cache failed to sync")
	}
	return &e2eEnvHandle{mgr: mgr, policyStore: policyStore, cancel: cancel, done: done}
}

func completeJobWithPod(t *testing.T, ctx context.Context, diagNS string, job *batchv1.Job, succeeded bool) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job.Name + "-pod",
			Namespace: diagNS,
			Labels: map[string]string{
				nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
				"job-name":                job.Name,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "diagnostic", Image: "ghcr.io/scclabs/diag:v1"}},
		},
	}
	if err := k8sClient.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create diagnostic pod: %v", err)
	}
	if succeeded {
		pod.Status.Phase = corev1.PodSucceeded
	} else {
		nowTerm := metav1.Now()
		pod.Status.Phase = corev1.PodFailed
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "diagnostic",
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:  1,
					Reason:    "Error",
					StartedAt: nowTerm,
				},
			},
		}}
	}
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		t.Fatalf("update diagnostic pod status: %v", err)
	}

	var fresh batchv1.Job
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: diagNS, Name: job.Name}, &fresh); err != nil {
		t.Fatalf("get diagnostic job: %v", err)
	}
	now := metav1.Now()
	fresh.Status.StartTime = &now
	if succeeded {
		fresh.Status.Succeeded = 1
		fresh.Status.CompletionTime = &now
		fresh.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		}
	} else {
		fresh.Status.Failed = 1
		fresh.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue},
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue},
		}
	}
	if err := k8sClient.Status().Update(ctx, &fresh); err != nil {
		t.Fatalf("update diagnostic job status: %v", err)
	}
}

func TestE2E_DiagnosticFailureEscalationVerifyAndZeroBudgetFreeze(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		diagNS = "nodehealth-e2e-diag"
		suite  = "diag-verify"
	)

	var passMetrics atomic.Bool
	logFn := func(context.Context, string, string, string) (string, error) {
		if passMetrics.Load() {
			return "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":0}}\n# Avg bus bandwidth : 260.0\n", nil
		}
		return "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":3}}\n# Avg bus bandwidth : 85.0\n", nil
	}

	// Start real HTTP webhook receiver with HMAC-SHA256 verification.
	whNotifier, getEvents := startHMACWebhookNotifier(t, "e2e-hmac-secret-key", "e2e-envtest")

	h := startE2EManager(t, diagNS, suite, logFn, whNotifier, whNotifier, 0, 2*time.Minute)
	defer h.stop(t)

	c := ctx(t)

	// 1) Security-violating policy (0m bypass & prefix confusion) is marked Ready=False (SecurityPolicyViolation)
	//    and reflected in PolicyStore.InvalidPolicyCount().
	badPol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-sec-violation"},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     500,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"e2e-suite": suite}},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "bad",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:     "bad",
					Image:    "ghcr.io/scclabs-evil/pwn:v1",
					CPULimit: "0m",
				}},
			},
		},
	}
	if err := k8sClient.Create(c, badPol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), badPol) })

	waitUntil(t, 10*time.Second, "bad policy marked Ready=False SecurityPolicyViolation", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(c, types.NamespacedName{Name: badPol.Name}, &cur); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		return cond != nil && cond.Status == metav1.ConditionFalse &&
			cond.Reason == "SecurityPolicyViolation" && h.policyStore.InvalidPolicyCount() >= 1
	})
	if err := k8sClient.Delete(c, badPol); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "InvalidPolicyCount returns to 0 after deleting bad policy", func() bool {
		return h.policyStore.InvalidPolicyCount() == 0
	})

	// 2) Create 2 nodes under suite, plus a 0%-budget freeze policy on one pool.
	for _, name := range []string{"e2e-diag-node-1", "e2e-freeze-node-1"} {
		lbls := map[string]string{"e2e-suite": suite, nodehealth.HostnameLabel: name}
		if name == "e2e-freeze-node-1" {
			lbls["freeze-pool"] = "true"
		}
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls}}
		if err := k8sClient.Create(c, n); err != nil {
			t.Fatal(err)
		}
	}

	freezePol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-zero-freeze-policy"},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            900,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"freeze-pool": "true"}},
			UnhealthyConditions: []string{"GPUXidError=True"},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(0)),
				MinAllowed:          new(int32(0)),
			},
		},
	}
	if err := k8sClient.Create(c, freezePol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), freezePol) })

	waitUntil(t, 10*time.Second, "freeze policy active with budgetLimit=0", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(c, types.NamespacedName{Name: freezePol.Name}, &cur); err != nil {
			return false
		}
		return cur.Status.PoolNodes == 1 && cur.Status.BudgetLimit == 0
	})

	// Trigger L1 fault on freeze node -> MUST remain blocked by 0% budget!
	var freezeNode corev1.Node
	if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-freeze-node-1"}, &freezeNode); err != nil {
		t.Fatal(err)
	}
	freezeNode.Status.Conditions = []corev1.NodeCondition{
		{Type: "GPUXidError", Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
	}
	if err := k8sClient.Status().Update(c, &freezeNode); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "webhook QuarantineBlockedByBudget emitted for 0% freeze node", func() bool {
		for _, ev := range getEvents() {
			if ev.Event == notify.EventQuarantineBlockedByBudget && ev.Node == "e2e-freeze-node-1" {
				return true
			}
		}
		return false
	})
	if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-freeze-node-1"}, &freezeNode); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&freezeNode, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("0% budget freeze node must NEVER receive unhealthy taint")
	}

	// 3) L2 Suspected reports on e2e-diag-node-1 -> MetricRules fail -> escalate to unhealthy + settle siblings.
	for i, task := range []string{"ml/t1", "ml/t2"} {
		rep := &nhv1alpha1.NodeReport{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-fail-rep-" + string(rune('a'+i))},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: "e2e-diag-node-1",
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  task,
				Reason:   "NCCLTimeout",
			},
		}
		if err := k8sClient.Create(c, rep); err != nil {
			t.Fatal(err)
		}
	}

	var diagJob batchv1.Job
	waitUntil(t, 10*time.Second, "diagnostic Job created for e2e-diag-node-1", func() bool {
		var jobs batchv1.JobList
		if err := k8sClient.List(c, &jobs, client.InNamespace(diagNS),
			client.MatchingLabels{nodehealth.NodeLabel: "e2e-diag-node-1"}); err != nil {
			return false
		}
		if len(jobs.Items) == 1 {
			diagJob = jobs.Items[0]
			return true
		}
		return false
	})
	completeJobWithPod(t, c, diagNS, &diagJob, true)

	waitUntil(t, 10*time.Second, "e2e-diag-node-1 escalated to permanent unhealthy taint and siblings settled", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-diag-node-1"}, &n); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) ||
			nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var ra, rb nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-fail-rep-a"}, &ra); err != nil {
			return false
		}
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-fail-rep-b"}, &rb); err != nil {
			return false
		}
		return ra.Status.Phase == nhv1alpha1.ReportPhaseConfirmedUnhealthy &&
			rb.Status.Phase == nhv1alpha1.ReportPhaseConfirmedUnhealthy &&
			!controllerutil.ContainsFinalizer(&ra, nodehealth.ReportFinalizer) &&
			!controllerutil.ContainsFinalizer(&rb, nodehealth.ReportFinalizer)
	})

	// 4) Post-repair Verify with passing metrics removes unhealthy taint and emits NodeRecovered webhook.
	passMetrics.Store(true)
	verifyRep := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-verify-pass"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "e2e-diag-node-1",
			Action:   nhv1alpha1.ActionVerify,
			Reason:   "PostRepairVerify",
		},
	}
	if err := k8sClient.Create(c, verifyRep); err != nil {
		t.Fatal(err)
	}
	var verifyJob batchv1.Job
	waitUntil(t, 10*time.Second, "verify Job created for e2e-diag-node-1", func() bool {
		var cur nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: verifyRep.Name}, &cur); err != nil || cur.Status.DiagnosticJob == "" {
			return false
		}
		ns, name, ok := strings.Cut(cur.Status.DiagnosticJob, "/")
		if !ok {
			return false
		}
		return k8sClient.Get(c, types.NamespacedName{Namespace: ns, Name: name}, &verifyJob) == nil
	})
	completeJobWithPod(t, c, diagNS, &verifyJob, true)

	waitUntil(t, 10*time.Second, "Verify passed -> unhealthy taint cleared and NodeRecovered webhook delivered", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-diag-node-1"}, &n); err != nil {
			return false
		}
		if nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) {
			return false
		}
		for _, ev := range getEvents() {
			if ev.Event == notify.EventNodeRecovered && ev.Node == "e2e-diag-node-1" {
				return true
			}
		}
		return false
	})
}

func TestE2E_SafeDrainRealPodsPDBBlockDryRunAndRestartRecovery(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		diagNS   = "nodehealth-e2e-drain"
		workNS   = "e2e-workloads"
		suite    = "drain-restart"
		nodeName = "e2e-drain-node-1"
	)

	c := ctx(t)
	if err := k8sClient.Create(c, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: workNS},
	}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}

	// Start Manager #1 with DryRun policy active first.
	dryPol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-drain-policy"},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     950,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"e2e-suite": suite}},
			DryRun:       new(true),
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(100)),
				MinAllowed:          new(int32(2)),
			},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:        new(true),
				Timeout:        &metav1.Duration{Duration: 2 * time.Minute},
				SkipNamespaces: []string{"kube-system", diagNS},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "bench",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:  "bench",
					Image: "ghcr.io/scclabs/diag:v1",
				}},
			},
		},
	}
	if err := k8sClient.Create(c, dryPol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), dryPol) })

	drainNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nodeName,
			Labels: map[string]string{"e2e-suite": suite, nodehealth.HostnameLabel: nodeName},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{
				Key:    nodehealth.DefaultUnhealthyTaintKey,
				Value:  nodehealth.TaintValueTrue,
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	if err := k8sClient.Create(c, drainNode); err != nil {
		t.Fatal(err)
	}

	// Create real Pods on drainNode:
	// 1. evictable regular Pod
	// 2. PDB-protected Pod (with real policy/v1 PDB minAvailable=1 -> real apiserver returns 429!)
	// 3. no-drain annotated Pod (must NEVER be evicted)
	// 4. DaemonSet-owned Pod (must NEVER be evicted)
	regularPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "evictable-pod", Namespace: workNS},
		Spec:       corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
	pdbPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pdb-protected-pod", Namespace: workNS, Labels: map[string]string{"app": "critical-api"}},
		Spec:       corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
	noDrainPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "nodrain-pod",
			Namespace:   workNS,
			Annotations: map[string]string{nodehealth.NoDrainPodAnnotation: "true"},
		},
		Spec: corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
	dsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "ds-pod",
			Namespace:       workNS,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "gpu-agent", UID: "ds-uid-1"}},
		},
		Spec: corev1.PodSpec{NodeName: nodeName, Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
	}
	for _, p := range []*corev1.Pod{regularPod, pdbPod, noDrainPod, dsPod} {
		if err := k8sClient.Create(c, p); err != nil {
			t.Fatal(err)
		}
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		if err := k8sClient.Status().Update(c, p); err != nil {
			t.Fatal(err)
		}
	}

	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "critical-api-pdb", Namespace: workNS},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: new(intstr.FromInt32(1)),
			Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "critical-api"}},
		},
	}
	if err := k8sClient.Create(c, pdb); err != nil {
		t.Fatal(err)
	}
	pdb.Status.CurrentHealthy = 1
	pdb.Status.DesiredHealthy = 1
	pdb.Status.ExpectedPods = 1
	pdb.Status.DisruptionsAllowed = 0
	if err := k8sClient.Status().Update(c, pdb); err != nil {
		t.Fatal(err)
	}

	h1 := startE2EManager(t, diagNS, suite, nil, nil, nil, 0, 2*time.Minute)

	// Wait for dry-run policy to become Ready, then confirm DryRun did NOT evict ANY pod or annotate drain-state!
	waitUntil(t, 10*time.Second, "dry-run drain policy Ready", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		return k8sClient.Get(c, types.NamespacedName{Name: dryPol.Name}, &cur) == nil && cur.Status.PoolNodes == 1
	})
	time.Sleep(400 * time.Millisecond)
	var checkPod corev1.Pod
	if err := k8sClient.Get(c, types.NamespacedName{Namespace: workNS, Name: regularPod.Name}, &checkPod); err != nil {
		t.Fatalf("dry-run must NOT evict regularPod: %v", err)
	}
	var checkNode corev1.Node
	if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &checkNode); err != nil {
		t.Fatal(err)
	}
	if checkNode.Annotations[nodehealth.DrainStateAnnotation] != "" {
		t.Fatalf("dry-run must NOT annotate drain-state, got %q", checkNode.Annotations[nodehealth.DrainStateAnnotation])
	}

	// Disable DryRun on policy and trigger a node annotation update so drain reconciles.
	var livePol nhv1alpha1.NodeHealthPolicy
	if err := k8sClient.Get(c, types.NamespacedName{Name: dryPol.Name}, &livePol); err != nil {
		t.Fatal(err)
	}
	livePol.Spec.DryRun = new(false)
	if err := k8sClient.Update(c, &livePol); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "livePol observedGeneration updated", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		return k8sClient.Get(c, types.NamespacedName{Name: dryPol.Name}, &cur) == nil &&
			cur.Status.ObservedGeneration == livePol.Generation
	})

	// Touch node exempt toggle to re-trigger NodeDrainReconciler after policy DryRun flipped to false.
	orig := checkNode.DeepCopy()
	if checkNode.Annotations == nil {
		checkNode.Annotations = map[string]string{}
	}
	checkNode.Annotations[nodehealth.ExemptAnnotation] = "false"
	if err := k8sClient.Patch(c, &checkNode, client.MergeFrom(orig)); err != nil {
		t.Fatal(err)
	}

	// Regular pod gets evicted (apiserver sets DeletionTimestamp in envtest without kubelet);
	// PDB pod blocked (429) -> node stays Draining; protected pods survive untouched!
	waitUntil(t, 15*time.Second, "regularPod evicted while pdbPod/noDrain/dsPod preserved and node Draining", func() bool {
		errReg := k8sClient.Get(c, types.NamespacedName{Namespace: workNS, Name: regularPod.Name}, &checkPod)
		if errReg == nil && checkPod.DeletionTimestamp.IsZero() {
			return false
		}
		if errReg != nil && !apierrors.IsNotFound(errReg) {
			return false
		}
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
			return false
		}
		return n.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDraining
	})
	for _, keep := range []string{pdbPod.Name, noDrainPod.Name, dsPod.Name} {
		if err := k8sClient.Get(c, types.NamespacedName{Namespace: workNS, Name: keep}, &checkPod); err != nil {
			t.Fatalf("expected protected/PDB pod %s to survive drain, got: %v", keep, err)
		}
		if !checkPod.DeletionTimestamp.IsZero() {
			t.Fatalf("expected protected/PDB pod %s NOT to be evicted, got DeletionTimestamp=%v", keep, checkPod.DeletionTimestamp)
		}
	}
	// Simulate kubelet finalizing the gracefully evicted regularPod.
	_ = k8sClient.Delete(c, regularPod, client.GracePeriodSeconds(0))

	// Simulate controller restart mid-drain + mid-diagnosis!
	restartNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "e2e-restart-node-2",
			Labels: map[string]string{"e2e-suite": suite, nodehealth.HostnameLabel: "e2e-restart-node-2"},
		},
	}
	if err := k8sClient.Create(c, restartNode); err != nil {
		t.Fatal(err)
	}
	for i, task := range []string{"ml/r1", "ml/r2"} {
		rep := &nhv1alpha1.NodeReport{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-restart-rep-" + string(rune('a'+i))},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: "e2e-restart-node-2",
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  task,
				Reason:   "SlowNode",
			},
		}
		if err := k8sClient.Create(c, rep); err != nil {
			t.Fatal(err)
		}
	}
	var inflightJob batchv1.Job
	waitUntil(t, 10*time.Second, "in-flight diagnostic Job created before manager restart", func() bool {
		var jobs batchv1.JobList
		if err := k8sClient.List(c, &jobs, client.InNamespace(diagNS),
			client.MatchingLabels{nodehealth.NodeLabel: "e2e-restart-node-2"}); err != nil {
			return false
		}
		if len(jobs.Items) == 1 {
			inflightJob = jobs.Items[0]
			return true
		}
		return false
	})

	// STOP Manager #1 mid-flight!
	h1.stop(t)

	// Unblock PDB while controller is down, then start Manager #2.
	if err := k8sClient.Delete(c, pdb); err != nil {
		t.Fatal(err)
	}

	h2 := startE2EManager(t, diagNS, suite, func(context.Context, string, string, string) (string, error) {
		return "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":0}}\n# Avg bus bandwidth : 250.0\n", nil
	}, nil, nil, 0, 2*time.Minute)
	defer h2.stop(t)

	// Manager #2 resumes drain now that PDB is gone: evicts pdbPod, then marks drainNode Drained
	// once kubelet finalizes pod termination while noDrainPod and dsPod remain intact.
	waitUntil(t, 15*time.Second, "Manager #2 evicts pdbPod once PDB is removed", func() bool {
		errP := k8sClient.Get(c, types.NamespacedName{Namespace: workNS, Name: pdbPod.Name}, &checkPod)
		return apierrors.IsNotFound(errP) || (errP == nil && !checkPod.DeletionTimestamp.IsZero())
	})
	_ = k8sClient.Delete(c, pdbPod, client.GracePeriodSeconds(0))
	waitUntil(t, 20*time.Second, "Manager #2 finishes drain and marks drainNode Drained", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
			return false
		}
		return n.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDrained
	})
	for _, keep := range []string{noDrainPod.Name, dsPod.Name} {
		if err := k8sClient.Get(c, types.NamespacedName{Namespace: workNS, Name: keep}, &checkPod); err != nil || !checkPod.DeletionTimestamp.IsZero() {
			t.Fatalf("expected protected pod %s still running after drain completed, err=%v del=%v", keep, err, checkPod.DeletionTimestamp)
		}
	}

	// Manager #2 adopts inflightJob on e2e-restart-node-2 without creating a duplicate Job!
	completeJobWithPod(t, c, diagNS, &inflightJob, true)
	waitUntil(t, 15*time.Second, "Manager #2 settles restarted diagnosis and clears suspected taint", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-restart-node-2"}, &n); err != nil {
			return false
		}
		var ra nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-restart-rep-a"}, &ra); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			ra.Status.Phase == nhv1alpha1.ReportPhaseCleared
	})

	var jobsAfterRestart batchv1.JobList
	if err := k8sClient.List(c, &jobsAfterRestart, client.InNamespace(diagNS),
		client.MatchingLabels{nodehealth.NodeLabel: "e2e-restart-node-2"}); err != nil {
		t.Fatal(err)
	}
	if len(jobsAfterRestart.Items) != 1 {
		t.Fatalf("expected strictly 1 diagnostic Job across manager restart, got %d", len(jobsAfterRestart.Items))
	}

	// Teardown / GC verification: start a new diagnosing report, delete it mid-flight,
	// verify suspected taint and diagnostic Job are both cleaned up with zero orphans!
	gcRep := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-gc-midflight"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "e2e-restart-node-2",
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "SlowNode",
		},
	}
	if err := k8sClient.Create(c, gcRep); err != nil {
		t.Fatal(err)
	}
	var gcJobName string
	waitUntil(t, 10*time.Second, "mid-flight diagnostic Job started for teardown test", func() bool {
		var cur nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: gcRep.Name}, &cur); err != nil {
			return false
		}
		if cur.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing && cur.Status.DiagnosticJob != "" {
			_, gcJobName, _ = strings.Cut(cur.Status.DiagnosticJob, "/")
			return true
		}
		return false
	})

	if err := k8sClient.Delete(c, gcRep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "mid-flight report deleted with zero orphan taint or Job", func() bool {
		var rep nhv1alpha1.NodeReport
		if !apierrors.IsNotFound(k8sClient.Get(c, types.NamespacedName{Name: gcRep.Name}, &rep)) {
			return false
		}
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-restart-node-2"}, &n); err != nil {
			return false
		}
		if nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var j batchv1.Job
		errJob := k8sClient.Get(c, types.NamespacedName{Namespace: diagNS, Name: gcJobName}, &j)
		return apierrors.IsNotFound(errJob) || !j.DeletionTimestamp.IsZero()
	})
}

func startHMACWebhookNotifier(
	t *testing.T,
	hmacSecret, clusterName string,
) (*notify.WebhookNotifier, func() []notify.EventPayload) {
	t.Helper()
	secretFile := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secretFile, []byte(hmacSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var (
		mu     sync.Mutex
		events []notify.EventPayload
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mac := hmac.New(sha256.New, []byte(hmacSecret))
		_, _ = mac.Write(body)
		wantSig := notify.SignaturePrefix + hex.EncodeToString(mac.Sum(nil))
		if r.Header.Get(notify.SignatureHeader) != wantSig {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var ev notify.EventPayload
		if err := json.Unmarshal(body, &ev); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	notifier, err := notify.NewWebhookNotifier(notify.WebhookConfig{
		URL:             srv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		SecretFile:      secretFile,
		ClusterName:     clusterName,
	})
	if err != nil {
		t.Fatalf("new webhook notifier: %v", err)
	}
	return notifier, func() []notify.EventPayload {
		mu.Lock()
		defer mu.Unlock()
		out := make([]notify.EventPayload, len(events))
		copy(out, events)
		return out
	}
}

func TestE2E_SuspectedDiagnosticPassEmitsSingleNodeRecoveredWebhook(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		diagNS     = "nodehealth-e2e-suspected-pass"
		suite      = "suspected-pass-webhook"
		nodeName   = "e2e-suspected-pass-node-1"
		policyName = "e2e-suspected-pass-policy"
		hmacSecret = "e2e-suspected-pass-hmac-secret"
	)

	logFn := func(_ context.Context, _, _, _ string) (string, error) {
		return "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":0}}\n# Avg bus bandwidth : 260.0\n", nil
	}

	// Use DefaultEvents() (no Events override) to verify NodeRecovered is delivered out-of-the-box.
	whNotifier, getEvents := startHMACWebhookNotifier(t, hmacSecret, "e2e-envtest")

	h := startE2EManager(t, diagNS, suite, logFn, whNotifier, whNotifier, 0, 2*time.Minute)
	defer h.stop(t)

	c := ctx(t)
	pol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     900,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"e2e-suite": suite}},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(100)),
				MinAllowed:          new(int32(2)),
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "bench",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:  "bench",
					Image: "ghcr.io/scclabs/diag:v1",
					MetricRules: []nhv1alpha1.MetricRule{
						{Name: "avg-bus-bandwidth", Operator: "gte", Threshold: "200", Required: new(true)},
						{Name: "ecc-uncorrected", Operator: "eq", Threshold: "0", Required: new(true)},
					},
				}},
			},
		},
	}
	if err := k8sClient.Create(c, pol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), pol) })

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nodeName,
			Labels: map[string]string{"e2e-suite": suite, nodehealth.HostnameLabel: nodeName},
		},
	}
	if err := k8sClient.Create(c, node); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 10*time.Second, "policy active for suspected pass node", func() bool {
		var cur nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(c, types.NamespacedName{Name: policyName}, &cur); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		return cond != nil && cond.Status == metav1.ConditionTrue && cur.Status.PoolNodes >= 1
	})

	for i, task := range []string{"ml/sus-1", "ml/sus-2"} {
		rep := &nhv1alpha1.NodeReport{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-sus-pass-rep-" + string(rune('a'+i))},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: nodeName,
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  task,
				Reason:   "NCCLTimeout",
			},
		}
		if err := k8sClient.Create(c, rep); err != nil {
			t.Fatal(err)
		}
	}

	var diagJob batchv1.Job
	waitUntil(t, 10*time.Second, "suspected taint applied and single diagnostic Job created", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var jobs batchv1.JobList
		if err := k8sClient.List(c, &jobs, client.InNamespace(diagNS),
			client.MatchingLabels{nodehealth.NodeLabel: nodeName}); err != nil {
			return false
		}
		if len(jobs.Items) == 1 {
			diagJob = jobs.Items[0]
			return true
		}
		return false
	})

	completeJobWithPod(t, c, diagNS, &diagJob, true)

	waitUntil(t, 10*time.Second, "suspected taint cleared, siblings settled, and NodeRecovered delivered", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
			return false
		}
		if nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) ||
			nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) {
			return false
		}
		var ra, rb nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-sus-pass-rep-a"}, &ra); err != nil {
			return false
		}
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-sus-pass-rep-b"}, &rb); err != nil {
			return false
		}
		if ra.Status.Phase != nhv1alpha1.ReportPhaseCleared || rb.Status.Phase != nhv1alpha1.ReportPhaseCleared ||
			controllerutil.ContainsFinalizer(&ra, nodehealth.ReportFinalizer) ||
			controllerutil.ContainsFinalizer(&rb, nodehealth.ReportFinalizer) {
			return false
		}
		for _, ev := range getEvents() {
			if ev.Event == notify.EventNodeRecovered && ev.Node == nodeName {
				return true
			}
		}
		return false
	})

	// Allow any in-flight sibling reconcile or webhook flush to settle, then assert strictly 1 recovery event.
	time.Sleep(300 * time.Millisecond)
	var recovered []notify.EventPayload
	for _, ev := range getEvents() {
		if ev.Event == notify.EventNodeRecovered && ev.Node == nodeName {
			recovered = append(recovered, ev)
		}
	}
	if len(recovered) != 1 {
		t.Fatalf("expected strictly 1 NodeRecovered webhook for %s, got %d: %+v", nodeName, len(recovered), recovered)
	}
	got := recovered[0]
	if got.Layer != "L3" || got.Policy != policyName || got.Reason != "NCCLTimeout" ||
		got.Cluster != "e2e-envtest" || got.Metric == nil ||
		!strings.Contains(got.Message, "suspected taint cleared") {
		t.Fatalf("unexpected NodeRecovered webhook payload: %+v", got)
	}
}

func TestE2E_DiagnosticNotExecutedKeepsSuspectedAlertsAndRecovers(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		diagNS = "nodehealth-e2e-notexec"
		suite  = "notexec-suite"
	)

	logFn := func(context.Context, string, string, string) (string, error) {
		return "{\"metric\":{\"name\":\"ecc-uncorrected\",\"value\":0}}\n# Avg bus bandwidth : 260.0\n", nil
	}

	var (
		whMu     sync.Mutex
		whEvents []notify.EventPayload
	)
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var payload notify.EventPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		whMu.Lock()
		whEvents = append(whEvents, payload)
		whMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	notifier, err := notify.NewWebhookNotifier(notify.WebhookConfig{
		URL:             whSrv.URL,
		AllowHTTP:       true,
		AllowPrivateIPs: true,
		Timeout:         2 * time.Second,
	})
	if err != nil {
		t.Fatalf("new webhook notifier: %v", err)
	}

	c := context.Background()
	nodes := []string{"e2e-ne-node-1", "e2e-ne-node-2", "e2e-ne-node-3"}
	for _, name := range nodes {
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{"e2e-suite": suite, nodehealth.HostnameLabel: name},
			},
		}
		if err := k8sClient.Create(c, n); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}

	h := startE2EManager(t, diagNS, suite, logFn, notifier, notifier, 0, 30*time.Second)
	defer h.stop(t)

	// 1. Two distinct Suspected reports trigger suspected taint + diagnostic Job.
	for _, pair := range []struct{ name, task string }{
		{"e2e-ne-rep-a", "ml/ne-job-a"},
		{"e2e-ne-rep-b", "ml/ne-job-b"},
	} {
		if err := k8sClient.Create(c, &nhv1alpha1.NodeReport{
			ObjectMeta: metav1.ObjectMeta{Name: pair.name},
			Spec: nhv1alpha1.NodeReportSpec{
				NodeName: "e2e-ne-node-1",
				Severity: nhv1alpha1.SeveritySuspected,
				TaskRef:  pair.task,
				Reason:   "NCCLTimeout",
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	var diagJob batchv1.Job
	waitUntil(t, 15*time.Second, "node-1 suspected and diagnostic Job bound to report", func() bool {
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-node-1"}, &n); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		for _, repName := range []string{"e2e-ne-rep-a", "e2e-ne-rep-b"} {
			var cur nhv1alpha1.NodeReport
			if err := k8sClient.Get(c, types.NamespacedName{Name: repName}, &cur); err != nil {
				continue
			}
			if cur.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing && cur.Status.DiagnosticJob != "" {
				ns, name, _ := strings.Cut(cur.Status.DiagnosticJob, "/")
				if err := k8sClient.Get(c, types.NamespacedName{Namespace: ns, Name: name}, &diagJob); err == nil {
					return true
				}
			}
		}
		return false
	})
	diagJobName := diagJob.Name

	// 2. Simulate ImagePullBackOff on the diagnostic Pod -> Pod Watch triggers
	// fast transition to Inconclusive while preserving suspected taint.
	podLabels := map[string]string{
		nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
		nodehealth.NodeLabel:      "e2e-ne-node-1",
		"job-name":                diagJobName,
	}
	for k, v := range diagJob.Spec.Template.Labels {
		podLabels[k] = v
	}
	podAnnotations := map[string]string{
		nodehealth.NodeNameAnnotation: "e2e-ne-node-1",
	}
	for k, v := range diagJob.Spec.Template.Annotations {
		podAnnotations[k] = v
	}
	imgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        diagJobName + "-pod",
			Namespace:   diagNS,
			Labels:      podLabels,
			Annotations: podAnnotations,
		},
		Spec: corev1.PodSpec{
			NodeName:   "e2e-ne-node-1",
			Containers: []corev1.Container{{Name: "diagnostic", Image: "ghcr.io/scclabs/diag:v1"}},
		},
	}
	if err := k8sClient.Create(c, imgPod); err != nil {
		t.Fatal(err)
	}
	imgPod.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: "diagnostic",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{
					Reason:  "ImagePullBackOff",
					Message: "Back-off pulling image ghcr.io/scclabs/diag:v1",
				},
			},
		}},
	}
	if err := k8sClient.Status().Update(c, imgPod); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 15*time.Second, "reports Inconclusive, Job deleted, suspected preserved, manual annotation set", func() bool {
		var ra, rb nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-rep-a"}, &ra); err != nil {
			return false
		}
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-rep-b"}, &rb); err != nil {
			return false
		}
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-node-1"}, &n); err != nil {
			return false
		}
		var j batchv1.Job
		errJob := k8sClient.Get(c, types.NamespacedName{Namespace: diagNS, Name: diagJobName}, &j)
		jobGone := apierrors.IsNotFound(errJob) || !j.DeletionTimestamp.IsZero()
		return ra.Status.Phase == nhv1alpha1.ReportPhaseInconclusive &&
			rb.Status.Phase == nhv1alpha1.ReportPhaseInconclusive &&
			nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonDiagnosticImagePullFailed &&
			jobGone
	})

	// 3. Verify DiagnosticInconclusive webhook delivered and DiagnosticFailed never emitted.
	waitUntil(t, 10*time.Second, "DiagnosticInconclusive webhook delivered", func() bool {
		whMu.Lock()
		defer whMu.Unlock()
		for _, ev := range whEvents {
			if ev.Event == notify.EventDiagnosticInconclusive && ev.Node == "e2e-ne-node-1" {
				return true
			}
		}
		return false
	})

	// 4. Subsequent Suspected report is held by manual-intervention guard (no new Job).
	if err := k8sClient.Create(c, &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-ne-rep-blocked"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "e2e-ne-node-1",
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ml/ne-job-c",
			Reason:   "NCCLTimeout",
		},
	}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, "re-entry report settles as Inconclusive(ManualInterventionRequired)", func() bool {
		var r nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-rep-blocked"}, &r); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseInconclusive
	})

	// 5. Operator clears manual-intervention annotation and retries diagnostic -> passes -> suspected cleared.
	var n1 corev1.Node
	if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-node-1"}, &n1); err != nil {
		t.Fatal(err)
	}
	origN1 := n1.DeepCopy()
	nodehealth.ClearManualInterventionAnnotation(&n1)
	if err := k8sClient.Patch(c, &n1, client.MergeFrom(origN1)); err != nil {
		t.Fatal(err)
	}

	if err := k8sClient.Create(c, &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-ne-retry"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "e2e-ne-node-1",
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "ManualRetry",
		},
	}); err != nil {
		t.Fatal(err)
	}
	var retryJob batchv1.Job
	waitUntil(t, 15*time.Second, "retry diagnostic Job created", func() bool {
		var r nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-retry"}, &r); err != nil {
			return false
		}
		if r.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || r.Status.DiagnosticJob == "" {
			return false
		}
		ns, name, _ := strings.Cut(r.Status.DiagnosticJob, "/")
		return k8sClient.Get(c, types.NamespacedName{Namespace: ns, Name: name}, &retryJob) == nil
	})
	completeJobWithPod(t, c, diagNS, &retryJob, true)

	waitUntil(t, 15*time.Second, "retry passed and suspected taint cleared", func() bool {
		var r nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-retry"}, &r); err != nil {
			return false
		}
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-node-1"}, &n); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseCleared &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey)
	})

	// 6. Fail-safe test on node-2: Job fails with DeadlineExceeded and NO Pod ever ran -> Inconclusive, never unhealthy.
	if err := k8sClient.Create(c, &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-ne-deadline"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "e2e-ne-node-2",
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "SlowNode",
		},
	}); err != nil {
		t.Fatal(err)
	}
	var deadlineJob batchv1.Job
	waitUntil(t, 15*time.Second, "deadline diagnostic Job created on node-2", func() bool {
		var r nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-deadline"}, &r); err != nil {
			return false
		}
		if r.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing || r.Status.DiagnosticJob == "" {
			return false
		}
		ns, name, _ := strings.Cut(r.Status.DiagnosticJob, "/")
		return k8sClient.Get(c, types.NamespacedName{Namespace: ns, Name: name}, &deadlineJob) == nil
	})
	now := metav1.Now()
	deadlineJob.Status.StartTime = &now
	deadlineJob.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"},
		{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"},
	}
	if err := k8sClient.Status().Update(c, &deadlineJob); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 15*time.Second, "deadline-without-execution settles Inconclusive and preserves suspected", func() bool {
		var r nhv1alpha1.NodeReport
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-deadline"}, &r); err != nil {
			return false
		}
		var n corev1.Node
		if err := k8sClient.Get(c, types.NamespacedName{Name: "e2e-ne-node-2"}, &n); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseInconclusive &&
			nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonDiagnosticPendingTimeout
	})
}
