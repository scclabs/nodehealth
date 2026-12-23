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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

type v5E2ENotifier struct {
	mu     sync.Mutex
	events []notify.EventPayload
}

func (n *v5E2ENotifier) Notify(p notify.EventPayload) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.events = append(n.events, p)
}

func (n *v5E2ENotifier) count(evName string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, e := range n.events {
		if e.Event == evName {
			c++
		}
	}
	return c
}

func v5NewScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(batchv1.AddToScheme(s))
	utilruntime.Must(eventsv1.AddToScheme(s))
	utilruntime.Must(nhv1alpha1.AddToScheme(s))
	return s
}

func v5EnsureNamespace(t *testing.T, name string) {
	t.Helper()
	err := k8sClient.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func v5CreateReadyNode(
	t *testing.T,
	name, suite, zone string,
	extraLabels, extraAnn map[string]string,
	taints ...corev1.Taint,
) *corev1.Node {
	t.Helper()
	lbls := map[string]string{
		"v5-suite":                    suite,
		nodehealth.HostnameLabel:      name,
		"nvidia.com/gpu.product":      "H100-SXM5-80GB",
		"topology.kubernetes.io/zone": zone,
	}
	for k, v := range extraLabels {
		lbls[k] = v
	}
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      lbls,
			Annotations: extraAnn,
		},
		Spec: corev1.NodeSpec{Taints: taints},
	}
	if err := k8sClient.Create(context.Background(), n); err != nil {
		t.Fatalf("create node %s: %v", name, err)
	}
	n.Status.Conditions = []corev1.NodeCondition{{
		Type:   corev1.NodeReady,
		Status: corev1.ConditionTrue,
	}}
	if err := k8sClient.Status().Update(context.Background(), n); err != nil {
		t.Fatalf("update ready status node %s: %v", name, err)
	}
	t.Cleanup(func() {
		var cur corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: name}, &cur); err == nil {
			if len(cur.Finalizers) > 0 {
				cur.Finalizers = nil
				_ = k8sClient.Update(context.Background(), &cur)
			}
			_ = k8sClient.Delete(context.Background(), &cur)
		}
	})
	return n
}

func v5CompleteDiagJob(t *testing.T, ns, name string, succeeded bool) {
	t.Helper()
	var job batchv1.Job
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &job); err != nil {
		t.Fatalf("get diagnostic job %s/%s: %v", ns, name, err)
	}
	now := metav1.Now()
	job.Status.StartTime = &now
	if succeeded {
		job.Status.CompletionTime = &now
		job.Status.Succeeded = 1
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
		}
	} else {
		job.Status.Failed = 1
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded"},
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded"},
		}
	}
	if err := k8sClient.Status().Update(context.Background(), &job); err != nil {
		t.Fatalf("update diagnostic job %s/%s status: %v", ns, name, err)
	}
}

func v5StartFailoverFaultMgr(
	t *testing.T,
	suite, diagNS string,
	allowCrossTopo bool,
	resTTL time.Duration,
	notifier notify.Notifier,
) (*nodehealth.StandbyFailoverReconciler, *nodehealth.NodeVictimTracker, func()) {
	t.Helper()
	runCtx, cancel := context.WithCancel(context.Background())
	s := v5NewScheme()

	diagSel := labels.SelectorFromSet(labels.Set{nodehealth.ManagedByLabel: nodehealth.ManagedByValue})
	suiteSel := labels.SelectorFromSet(labels.Set{"v5-suite": suite})
	stableLabels := nodehealth.DefaultFailoverStableOwnerLabelKeys()
	targetResources := nodehealth.DefaultFailoverTargetResources()
	matchLabels := nodehealth.DefaultFailoverMatchNodeLabels()
	topoLabels := nodehealth.DefaultFailoverTopologyLabels()

	mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
		Scheme:                 s,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: new(true)},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Label: suiteSel, Transform: nodehealth.TransformNodeForCache},
				&corev1.Pod{}:  {Transform: nodehealth.NewFailoverPodTransform(diagNS, stableLabels, targetResources)},
				&batchv1.Job{}: {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
			},
		},
	})
	if err != nil {
		cancel()
		t.Fatalf("new manager: %v", err)
	}

	condRules, err := nodehealth.ParseConditionRules([]string{"GPUXidError=True"})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	poolTracker := nodehealth.NewPoolTracker(suiteSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
	poolTracker.SetBudgetParams(100, 10)
	policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
		UnhealthyConditions:      condRules,
		DrainEnabled:             true,
		DrainTimeout:             5 * time.Second,
		DrainSkipNamespaces:      []string{"kube-system", diagNS},
		StandbyTargetPerTopology: 1,
		Budget: nodehealth.QuarantineBudget{
			MaxUnhealthyPercent: 100,
			MinAllowed:          10,
			PoolSelector:        suiteSel,
			Tracker:             poolTracker,
		},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:        "busybox:1.36",
			TmpSizeLimit: nodehealth.DefaultTmpSizeLimit,
		},
	}, poolTracker)

	victimTracker := nodehealth.NewNodeVictimTracker(targetResources, stableLabels, 10*time.Minute)
	nodeIndex := nodehealth.NewFailoverNodeIndex(
		nodehealth.DefaultUnhealthyTaintKey,
		nodehealth.DefaultSuspectedTaintKey,
		nodehealth.DefaultStandbyTaintKey,
		nodehealth.DefaultReservedTaintKey,
		matchLabels,
		topoLabels,
	)

	nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		cancel()
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(nodeIndex); err != nil {
		cancel()
		t.Fatal(err)
	}
	if _, err := nodeInf.AddEventHandler(victimTracker.NodeDeleteHandler()); err != nil {
		cancel()
		t.Fatal(err)
	}
	podInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Pod{})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if _, err := podInf.AddEventHandler(victimTracker); err != nil {
		cancel()
		t.Fatal(err)
	}

	failoverRec := &nodehealth.StandbyFailoverReconciler{
		Client:                     mgr.GetClient(),
		Policies:                   policyStore,
		VictimTracker:              victimTracker,
		NodeIndex:                  nodeIndex,
		Notifier:                   notifier,
		ReservationTTL:             resTTL,
		MatchNodeLabels:            matchLabels,
		TopologyMatchLabels:        topoLabels,
		AllowCrossTopologyFallback: allowCrossTopo,
	}
	if err := failoverRec.SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := (&nodehealth.NodeDrainReconciler{
		Client:       mgr.GetClient(),
		PodReader:    mgr.GetAPIReader(),
		Policies:     policyStore,
		DrainTimeout: 5 * time.Second,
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
		VictimTracker:       victimTracker,
		StandbyRefill:       failoverRec,
		LogReader: func(context.Context, string, string, string) (string, error) {
			return "ok\n", nil
		},
	}).SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = mgr.Start(runCtx)
	}()
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		cancel()
		<-done
		t.Fatal("failover fault manager cache failed to sync")
	}
	stop := func() {
		cancel()
		<-done
	}
	return failoverRec, victimTracker, stop
}

func TestE2E_StandbyFailoverFaultInjectionAndCrashRecovery(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		suite  = "v5-fo-fault"
		diagNS = "nh-v5-fo-diag"
		workNS = "nh-v5-fo-work"
	)
	v5EnsureNamespace(t, diagNS)
	v5EnsureNamespace(t, workNS)

	notifier := &v5E2ENotifier{}
	failoverRec, _, stop1 := v5StartFailoverFaultMgr(t, suite, diagNS, false, 2*time.Second, notifier)
	stopped1 := false
	t.Cleanup(func() {
		if !stopped1 {
			stop1()
		}
	})

	standbyTaint := corev1.Taint{
		Key:    nodehealth.DefaultStandbyTaintKey,
		Value:  nodehealth.TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	}
	unhealthyTaint := corev1.Taint{
		Key:    nodehealth.DefaultUnhealthyTaintKey,
		Value:  nodehealth.TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	}

	// 1. Seed 1 healthy spare, 1 exempt spare, 1 deleting spare, and 1 cross-zone spare.
	v5CreateReadyNode(t, "v5-fo-spare-ok", suite, "az-1", nil, nil, standbyTaint)
	v5CreateReadyNode(t, "v5-fo-spare-exempt", suite, "az-1", nil, map[string]string{
		nodehealth.ExemptAnnotation: "true",
	}, standbyTaint)
	delSpare := v5CreateReadyNode(t, "v5-fo-spare-del", suite, "az-1", nil, nil, standbyTaint)
	delSpare.Finalizers = []string{"test.scclabs.dev/hold"}
	if err := k8sClient.Update(context.Background(), delSpare); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Delete(context.Background(), delSpare); err != nil {
		t.Fatal(err)
	}
	v5CreateReadyNode(t, "v5-fo-spare-az2", suite, "az-2", nil, nil, standbyTaint)

	// 2. Concurrent race: 2 unhealthy nodes in az-1 (with Drain also active on bad-1) race for 1 valid spare.
	nowStr := time.Now().UTC().Format(time.RFC3339)
	v5CreateReadyNode(t, "v5-fo-bad-1", suite, "az-1", nil, map[string]string{
		nodehealth.QuarantinedAtAnnotation:  nowStr,
		nodehealth.FailoverVictimAnnotation: "aaaa1111bbbb2222",
	}, unhealthyTaint)
	v5CreateReadyNode(t, "v5-fo-bad-2", suite, "az-1", nil, map[string]string{
		nodehealth.QuarantinedAtAnnotation:  nowStr,
		nodehealth.FailoverVictimAnnotation: "cccc3333dddd4444",
	}, unhealthyTaint)

	// Exactly v5-fo-spare-ok is reserved; exempt, deleting, and cross-zone spares stay untouched;
	// the unserved bad node fires StandbyUnavailable alert.
	waitUntil(t, 15*time.Second, "v5-fo-spare-ok reserved and StandbyUnavailable emitted", func() bool {
		var sp corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-fo-spare-ok"}, &sp); err != nil {
			return false
		}
		_, reserved := nodehealth.TaintValue(&sp, nodehealth.DefaultReservedTaintKey)
		return reserved && notifier.count(notify.EventStandbyUnavailable) >= 1
	})

	for _, untouched := range []string{"v5-fo-spare-exempt", "v5-fo-spare-del", "v5-fo-spare-az2"} {
		var sp corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: untouched}, &sp); err != nil {
			t.Fatal(err)
		}
		if nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey) {
			t.Fatalf("expected ineligible spare %s NOT reserved", untouched)
		}
	}

	// 3. TTL expiry: v5-fo-spare-ok was never claimed, so after 2s TTL it must return to standby=true.
	waitUntil(t, 15*time.Second, "unclaimed reservation expires and returns to standby", func() bool {
		var sp corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-fo-spare-ok"}, &sp); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey) &&
			nodehealth.HasTaint(&sp, nodehealth.DefaultStandbyTaintKey)
	})

	// 4. Reserved spare turning Unschedulable must abort stale reservation (no standby re-added).
	v5CreateReadyNode(t, "v5-fo-spare-cordoned", suite, "az-3", nil, map[string]string{
		nodehealth.ReservedUntilAnnotation:      time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339),
		nodehealth.ReservedForBadNodeAnnotation: "some-bad/2026-12-22T00:00:00Z",
	}, corev1.Taint{
		Key:    nodehealth.DefaultReservedTaintKey,
		Value:  "eeee5555ffff6666",
		Effect: corev1.TaintEffectNoSchedule,
	})
	var cordoned corev1.Node
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-fo-spare-cordoned"}, &cordoned); err != nil {
		t.Fatal(err)
	}
	cordoned.Spec.Unschedulable = true
	if err := k8sClient.Update(context.Background(), &cordoned); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "cordoned reserved spare aborts reservation without restoring standby", func() bool {
		var sp corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-fo-spare-cordoned"}, &sp); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey) &&
			!nodehealth.HasTaint(&sp, nodehealth.DefaultStandbyTaintKey) &&
			sp.Annotations[nodehealth.ReservedUntilAnnotation] == ""
	})

	// 5. Concurrent Verify refill reservation guard against target=1 in az-4 (0 existing spares).
	recA := v5CreateReadyNode(t, "v5-fo-refill-a", suite, "az-4", nil, nil)
	recB := v5CreateReadyNode(t, "v5-fo-refill-b", suite, "az-4", nil, nil)
	okA, err := failoverRec.ShouldRefillStandby(context.Background(), recA, 1)
	if err != nil || !okA {
		t.Fatalf("expected recA allowed to refill az-4, ok=%v err=%v", okA, err)
	}
	okB, err := failoverRec.ShouldRefillStandby(context.Background(), recB, 1)
	if err != nil || okB {
		t.Fatalf("expected concurrent recB blocked from overshooting target=1, ok=%v err=%v", okB, err)
	}
	failoverRec.ReleaseStandbyRefill(recA.Name)

	// 6. Crash recovery: stop manager, pre-stage a bad node missing failover-allocated and an already-reserved spare,
	// plus an extra idle spare; restart manager and assert backfill without double-allocating the extra spare.
	stop1()
	stopped1 = true

	crashToken := "2026-12-22T12:00:00Z"
	v5CreateReadyNode(t, "v5-fo-crash-bad", suite, "az-5", nil, map[string]string{
		nodehealth.QuarantinedAtAnnotation:  crashToken,
		nodehealth.FailoverVictimAnnotation: "9999888877776666",
	}, unhealthyTaint)
	v5CreateReadyNode(t, "v5-fo-crash-spare", suite, "az-5", nil, map[string]string{
		nodehealth.ReservedUntilAnnotation:      time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339),
		nodehealth.ReservedForBadNodeAnnotation: "v5-fo-crash-bad/" + crashToken,
	}, corev1.Taint{
		Key:    nodehealth.DefaultReservedTaintKey,
		Value:  "9999888877776666",
		Effect: corev1.TaintEffectNoSchedule,
	})
	v5CreateReadyNode(t, "v5-fo-crash-extra", suite, "az-5", nil, nil, standbyTaint)

	_, _, stop2 := v5StartFailoverFaultMgr(t, suite, diagNS, true, 5*time.Minute, notifier)
	defer stop2()

	waitUntil(t, 15*time.Second, "crash recovery backfills failover-allocated on v5-fo-crash-bad", func() bool {
		var bad corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-fo-crash-bad"}, &bad); err != nil {
			return false
		}
		return bad.Annotations[nodehealth.FailoverAllocatedAnnotation] == crashToken+":v5-fo-crash-spare"
	})
	var extra corev1.Node
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-fo-crash-extra"}, &extra); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&extra, nodehealth.DefaultReservedTaintKey) {
		t.Fatal("crash recovery double-allocated extra standby node")
	}
}

func TestE2E_FailoverWebhookAdmissionAndOptOut(t *testing.T) {
	s := v5NewScheme()
	defaulter := &nodehealth.FailoverPodDefaulter{}
	podWH := nodehealth.NewFailoverPodWebhook(s, defaulter)
	tplWH := &admission.Webhook{Handler: &nodehealth.FailoverTemplateHandler{Defaulter: defaulter}}

	mux := http.NewServeMux()
	mux.Handle("/mutate-pod", podWH)
	mux.Handle("/mutate-workload-template", tplWH)
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	postAdmission := func(path string, gvk metav1.GroupVersionKind, ns string, raw []byte) *admissionv1.AdmissionResponse {
		t.Helper()
		review := admissionv1.AdmissionReview{
			TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
			Request: &admissionv1.AdmissionRequest{
				UID:       "req-uid-1",
				Kind:      gvk,
				Namespace: ns,
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: raw},
			},
		}
		body, err := json.Marshal(review)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := srv.Client().Post(srv.URL+path, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s status=%d", path, resp.StatusCode)
		}
		var out admissionv1.AdmissionReview
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode AdmissionReview: %v", err)
		}
		if out.Response == nil || !out.Response.Allowed {
			t.Fatalf("expected allowed AdmissionResponse, got %+v", out.Response)
		}
		return out.Response
	}

	// 1. Eligible GPU JobSet Pod -> mutated with scclabs.dev/reserved-for toleration.
	gpuQty := resource.MustParse("8")
	gpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "js-worker-0",
			Namespace: "ml-prod",
			Labels:    map[string]string{nodehealth.DefaultJobSetNameLabelKey: "llm-70b"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{"nvidia.com/gpu": gpuQty},
					Limits:   corev1.ResourceList{"nvidia.com/gpu": gpuQty},
				},
			}},
		},
	}
	podRaw, _ := json.Marshal(gpuPod)
	podGVK := metav1.GroupVersionKind{Version: "v1", Kind: "Pod"}
	res1 := postAdmission("/mutate-pod", podGVK, "ml-prod", podRaw)
	if len(res1.Patch) == 0 {
		t.Fatal("expected non-empty JSON patch for eligible GPU Pod")
	}
	wantID := nodehealth.DeriveFailoverID(gpuPod, nil)
	if !bytes.Contains(res1.Patch, []byte(wantID)) {
		t.Fatalf("expected patch to contain failover ID %q, got %s", wantID, string(res1.Patch))
	}

	// 2. Idempotency: Pod already carrying scclabs.dev/reserved-for gets 0 patches.
	gpuPod.Spec.Tolerations = append(gpuPod.Spec.Tolerations, corev1.Toleration{
		Key:      nodehealth.DefaultReservedTaintKey,
		Operator: corev1.TolerationOpEqual,
		Value:    wantID,
		Effect:   corev1.TaintEffectNoSchedule,
	})
	podAlreadyRaw, _ := json.Marshal(gpuPod)
	res2 := postAdmission("/mutate-pod", podGVK, "ml-prod", podAlreadyRaw)
	if len(res2.Patch) != 0 {
		t.Fatalf("expected idempotent 0-patch response, got %s", string(res2.Patch))
	}

	// 3. DaemonSet GPU Pod gets 0 patches.
	ctrlTrue := true
	dsPod := gpuPod.DeepCopy()
	dsPod.Spec.Tolerations = nil
	dsPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "DaemonSet", Name: "gpu-plugin", UID: "ds-1", Controller: &ctrlTrue,
	}}
	dsRaw, _ := json.Marshal(dsPod)
	if res := postAdmission("/mutate-pod", podGVK, "ml-prod", dsRaw); len(res.Patch) != 0 {
		t.Fatalf("expected DaemonSet pod skipped, got %s", string(res.Patch))
	}

	// 4. JobSet template CREATE: mutates GPU replicatedJob, skips CPU-only replicatedJob,
	// and respects top-level scclabs.dev/failover-eligible: "false" opt-out.
	jsGVK := metav1.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"}
	jsBody := []byte(`{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind": "JobSet",
		"metadata": {"name": "llm-70b", "namespace": "ml-prod"},
		"spec": {
			"replicatedJobs": [
				{
					"name": "workers",
					"template": {
						"spec": {"template": {"spec": {"containers": [
							{"name": "t", "image": "busybox", "resources": {"limits": {"nvidia.com/gpu": "8"}}}
						]}}}
					}
				},
				{
					"name": "cpu-driver",
					"template": {
						"spec": {"template": {"spec": {"containers": [
							{"name": "d", "image": "busybox", "resources": {"limits": {"cpu": "2"}}}
						]}}}
					}
				}
			]
		}
	}`)
	resJS := postAdmission("/mutate-workload-template", jsGVK, "ml-prod", jsBody)
	if !bytes.Contains(resJS.Patch, []byte("/spec/replicatedJobs/0/template/spec/template/spec/tolerations")) ||
		bytes.Contains(resJS.Patch, []byte("/spec/replicatedJobs/1/")) {
		t.Fatalf("unexpected JobSet patch: %s", string(resJS.Patch))
	}

	jsOptOut := bytes.Replace(jsBody,
		[]byte(`"namespace": "ml-prod"`),
		[]byte(`"namespace": "ml-prod", "labels": {"scclabs.dev/failover-eligible": "false"}`), 1)
	if res := postAdmission("/mutate-workload-template", jsGVK, "ml-prod", jsOptOut); len(res.Patch) != 0 {
		t.Fatalf("expected top-level opt-out JobSet skipped, got %s", string(res.Patch))
	}
}

func TestE2E_EventBridgeAntiSpoofingAndActiveCapFlooding(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		suite     = "v5-ev-sec"
		diagNS    = "nh-v5-ev-diag"
		allowedNS = "nh-v5-ev-ml-prod"
		evilNS    = "nh-v5-ev-evil"
		nodeName  = "v5-ev-gpu-node-1"
	)
	for _, ns := range []string{diagNS, allowedNS, evilNS} {
		v5EnsureNamespace(t, ns)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	s := v5NewScheme()
	suiteSel := labels.SelectorFromSet(labels.Set{"v5-suite": suite})
	mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
		Scheme:                 s,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: new(true)},
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Label: suiteSel, Transform: nodehealth.TransformNodeForCache},
				&eventsv1.Event{}: {
					Field:     fields.OneTermEqualSelector("reason", nodehealth.SuspectedNodeFaultEventReason),
					Transform: nodehealth.TransformEventForCache,
				},
			},
		},
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}

	policyStore := nodehealth.NewStaticPolicyStore(nodehealth.ResolvedPolicy{
		Budget:            nodehealth.QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		MinDistinctTasks:  2,
		AggregationWindow: 30 * time.Minute,
	})
	if err := (&nodehealth.EventBridgeReconciler{
		Client:                  mgr.GetClient(),
		Policies:                policyStore,
		AllowedNamespaces:       []string{allowedNS},
		MaxEventAge:             nodehealth.DefaultEventBridgeMaxAge,
		MaxActiveReportsPerNode: 4,
		UseNodeIndex:            true,
		EnableFailover:          true,
	}).SetupWithManager(mgr); err != nil {
		cancel()
		t.Fatal(err)
	}
	// Index NodeReport.spec.nodeName as production main.go does.
	if err := mgr.GetFieldIndexer().IndexField(
		runCtx, &nhv1alpha1.NodeReport{}, nodehealth.NodeNameIndexField, nodehealth.ExtractNodeReportNodeName,
	); err != nil {
		cancel()
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = mgr.Start(runCtx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	if !mgr.GetCache().WaitForCacheSync(runCtx) {
		t.Fatal("event bridge security manager cache failed to sync")
	}

	v5CreateReadyNode(t, nodeName, suite, "az-1", nil, nil)
	t.Cleanup(func() {
		var reps nhv1alpha1.NodeReportList
		if err := k8sClient.List(context.Background(), &reps); err == nil {
			for i := range reps.Items {
				if reps.Items[i].Spec.NodeName == nodeName {
					_ = k8sClient.Delete(context.Background(), &reps.Items[i])
				}
			}
		}
	})

	now := time.Now().UTC()
	// 1. Pre-seed an active Patrol report (must NOT consume EventBridge active report cap).
	patrol := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "v5-ev-patrol-1"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeName,
			Action:   nhv1alpha1.ActionPatrol,
			Reason:   "IdlePatrol",
		},
	}
	if err := k8sClient.Create(context.Background(), patrol); err != nil {
		t.Fatal(err)
	}

	// 2. Spoofed cross-namespace Event: lives in evilNS, claims regarding.namespace=allowedNS.
	spoofEv := &eventsv1.Event{
		ObjectMeta:          metav1.ObjectMeta{Namespace: evilNS, Name: "v5-spoof-1"},
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              nodehealth.SuspectedNodeFaultEventReason,
		Action:              "ReportSuspected",
		ReportingController: "attacker",
		ReportingInstance:   "attacker-0",
		Regarding: corev1.ObjectReference{
			APIVersion: "jobset.x-k8s.io/v1alpha2",
			Kind:       "JobSet",
			Namespace:  allowedNS,
			Name:       "spoofed-task",
		},
		Related: &corev1.ObjectReference{APIVersion: "v1", Kind: "Node", Name: nodeName},
		Note:    fmt.Sprintf("node=%s source=attacker reason=NCCLTimeout: spoof", nodeName),
	}
	if err := k8sClient.Create(context.Background(), spoofEv); err != nil {
		t.Fatal(err)
	}

	// 3. Emit 6 legitimate distinct-task Events in allowedNS; active cap=4 must cap bridged reports at 4.
	for i := range 6 {
		ev := &eventsv1.Event{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: allowedNS,
				Name:      fmt.Sprintf("v5-legit-%d", i),
				Annotations: map[string]string{
					nodehealth.EvidenceSourceAnnotation: "tenant-pod",
				},
			},
			EventTime:           metav1.NewMicroTime(now),
			Type:                corev1.EventTypeWarning,
			Reason:              nodehealth.SuspectedNodeFaultEventReason,
			Action:              "ReportSuspected",
			ReportingController: "jobset-controller",
			ReportingInstance:   "jobset-0",
			Regarding: corev1.ObjectReference{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Namespace:  allowedNS,
				Name:       fmt.Sprintf("jobset-task-%d", i),
			},
			Related: &corev1.ObjectReference{APIVersion: "v1", Kind: "Node", Name: nodeName},
			Note:    fmt.Sprintf("node=%s source=jobset reason=NCCLTimeout: timeout-%d", nodeName, i),
		}
		if err := k8sClient.Create(context.Background(), ev); err != nil {
			t.Fatal(err)
		}
	}

	waitUntil(t, 15*time.Second, "4 capped bridged NodeReports created with JobSet victim and standard evidence-source",
		func() bool {
			var reps nhv1alpha1.NodeReportList
			if err := k8sClient.List(context.Background(), &reps); err != nil {
				return false
			}
			bridged := 0
			for i := range reps.Items {
				r := &reps.Items[i]
				if r.Spec.NodeName == nodeName && r.Spec.Action == nhv1alpha1.ActionReport {
					bridged++
				}
			}
			return bridged == 4
		})

	// Brief settle check: confirm no 5th report nor spoofed-task report ever materializes.
	time.Sleep(500 * time.Millisecond)
	var reps nhv1alpha1.NodeReportList
	if err := k8sClient.List(context.Background(), &reps); err != nil {
		t.Fatal(err)
	}
	bridged := 0
	for i := range reps.Items {
		r := &reps.Items[i]
		if r.Spec.NodeName != nodeName || r.Spec.Action != nhv1alpha1.ActionReport {
			continue
		}
		bridged++
		if r.Spec.TaskRef == allowedNS+"/spoofed-task" {
			t.Fatalf("spoofed cross-namespace Event bypassed namespace guard: %+v", r)
		}
		if r.Annotations[nodehealth.EvidenceSourceAnnotation] != "tenant-pod" {
			t.Fatalf("expected standard evidence-source forwarded, got %+v", r.Annotations)
		}
		if r.Annotations[nodehealth.FailoverVictimAnnotation] == "" {
			t.Fatalf("expected JobSet failover victim ID derived on report %s", r.Name)
		}
	}
	if bridged != 4 {
		t.Fatalf("expected exactly 4 active bridged reports (cap=4), got %d", bridged)
	}
}

func TestE2E_MultiShardIsolationAndExclusivePolicyStatus(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		suite   = "v5-shard"
		polName = "v5-shard-policy"
	)

	// Pick two node names that deterministically hash onto Shard 0 and Shard 1.
	shard0 := nodehealth.ShardConfig{ID: 0, Count: 2}
	shard1 := nodehealth.ShardConfig{ID: 1, Count: 2}
	var nodeS0, nodeS1 string
	for i := range 100 {
		cand := fmt.Sprintf("v5-shard-gpu-%02d", i)
		if nodeS0 == "" && shard0.OwnsNode(cand) {
			nodeS0 = cand
		}
		if nodeS1 == "" && shard1.OwnsNode(cand) {
			nodeS1 = cand
		}
		if nodeS0 != "" && nodeS1 != "" {
			break
		}
	}
	if nodeS0 == "" || nodeS1 == "" {
		t.Fatal("failed to pick node names for shard 0 and shard 1")
	}

	startShard := func(shard nodehealth.ShardConfig) func() {
		runCtx, cancel := context.WithCancel(context.Background())
		s := v5NewScheme()
		suiteSel := labels.SelectorFromSet(labels.Set{"v5-suite": suite})
		mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
			Scheme:                 s,
			Metrics:                metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress: "0",
			Controller:             ctrlconfig.Controller{SkipNameValidation: new(true)},
			Cache: cache.Options{
				DefaultTransform: nodehealth.TransformStripHeavyMetadata,
				ByObject: map[client.Object]cache.ByObject{
					&corev1.Node{}: {Label: suiteSel, Transform: nodehealth.TransformNodeForCache},
				},
			},
		})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		poolTracker := nodehealth.NewPoolTracker(suiteSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
		policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
			Budget: nodehealth.QuarantineBudget{MaxUnhealthyPercent: 100, MinAllowed: 4, PoolSelector: suiteSel, Tracker: poolTracker},
		}, poolTracker)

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
			Shard:    shard,
		}).SetupWithManager(mgr); err != nil {
			cancel()
			t.Fatal(err)
		}
		if err := (&nodehealth.NodeHealthPolicyReconciler{
			Client:                mgr.GetClient(),
			Policies:              policyStore,
			Shard:                 shard,
			StatusRefreshInterval: 500 * time.Millisecond,
		}).SetupWithManager(mgr); err != nil {
			cancel()
			t.Fatal(err)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = mgr.Start(runCtx)
		}()
		if !mgr.GetCache().WaitForCacheSync(runCtx) {
			cancel()
			<-done
			t.Fatalf("shard %d cache failed to sync", shard.ID)
		}
		return func() {
			cancel()
			<-done
		}
	}

	stopS0 := startShard(shard0)
	defer stopS0()
	stopS1 := startShard(shard1)
	defer stopS1()

	pol := &nhv1alpha1.NodeHealthPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: polName},
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{"v5-suite": suite}},
			UnhealthyConditions: []string{"GPUXidError=True"},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(100)),
				MinAllowed:          new(int32(4)),
			},
		},
	}
	if err := k8sClient.Create(context.Background(), pol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), pol) })

	n0 := v5CreateReadyNode(t, nodeS0, suite, "az-1", nil, nil)
	n1 := v5CreateReadyNode(t, nodeS1, suite, "az-1", nil, nil)

	// Flip GPUXidError=True on both nodes; Shard 0 must quarantine n0 and Shard 1 must quarantine n1.
	for _, n := range []*corev1.Node{n0, n1} {
		var cur corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: n.Name}, &cur); err != nil {
			t.Fatal(err)
		}
		cur.Status.Conditions = append(cur.Status.Conditions, corev1.NodeCondition{
			Type:   "GPUXidError",
			Status: corev1.ConditionTrue,
		})
		if err := k8sClient.Status().Update(context.Background(), &cur); err != nil {
			t.Fatal(err)
		}
	}

	waitUntil(t, 15*time.Second, "both shard-owned nodes quarantined and policy status updated by shard 0", func() bool {
		var g0, g1 corev1.Node
		var p nhv1alpha1.NodeHealthPolicy
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: nodeS0}, &g0); err != nil {
			return false
		}
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: nodeS1}, &g1); err != nil {
			return false
		}
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: polName}, &p); err != nil {
			return false
		}
		return nodehealth.HasTaint(&g0, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.HasTaint(&g1, nodehealth.DefaultUnhealthyTaintKey) &&
			p.Status.PoolNodes == 2 && p.Status.UnhealthyNodes == 2
	})
}

func TestE2E_ReportDeletionGCAndL3FailureBudgetEnforcement(t *testing.T) {
	if envCfg == nil {
		t.Fatal("envCfg not initialized")
	}
	const (
		suite  = "v5-gc-budget"
		diagNS = "nh-v5-gc-diag"
	)
	v5EnsureNamespace(t, diagNS)

	startMgr := func() func() {
		runCtx, cancel := context.WithCancel(context.Background())
		s := v5NewScheme()
		suiteSel := labels.SelectorFromSet(labels.Set{"v5-suite": suite})
		diagSel := labels.SelectorFromSet(labels.Set{nodehealth.ManagedByLabel: nodehealth.ManagedByValue})
		mgr, err := ctrl.NewManager(envCfg, ctrl.Options{
			Scheme:                 s,
			Metrics:                metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress: "0",
			Controller:             ctrlconfig.Controller{SkipNameValidation: new(true)},
			Cache: cache.Options{
				DefaultTransform: nodehealth.TransformStripHeavyMetadata,
				ByObject: map[client.Object]cache.ByObject{
					&corev1.Node{}: {Label: suiteSel, Transform: nodehealth.TransformNodeForCache},
					&corev1.Pod{}:  {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
					&batchv1.Job{}: {Namespaces: map[string]cache.Config{diagNS: {}}, Label: diagSel},
				},
			},
		})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		poolTracker := nodehealth.NewPoolTracker(suiteSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
		poolTracker.SetBudgetParams(5, 1) // 5% of 2 nodes = min 1
		policyStore := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
			Budget: nodehealth.QuarantineBudget{
				MaxUnhealthyPercent: 5,
				MinAllowed:          1,
				PoolSelector:        suiteSel,
				Tracker:             poolTracker,
			},
			MinDistinctTasks:  1,
			AggregationWindow: 30 * time.Minute,
			DefaultProfile: nodehealth.DiagnosticProfileConfig{
				Image:        "busybox:1.36",
				TmpSizeLimit: nodehealth.DefaultTmpSizeLimit,
			},
		}, poolTracker)

		nodeInf, err := mgr.GetCache().GetInformer(runCtx, &corev1.Node{})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if _, err := nodeInf.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
			cancel()
			t.Fatal(err)
		}
		if err := (&nodehealth.NodeReportReconciler{
			Client:              mgr.GetClient(),
			APIReader:           mgr.GetAPIReader(),
			Scheme:              mgr.GetScheme(),
			Policies:            policyStore,
			DiagnosticNamespace: diagNS,
			LogReader: func(context.Context, string, string, string) (string, error) {
				return "ok\n", nil
			},
		}).SetupWithManager(mgr); err != nil {
			cancel()
			t.Fatal(err)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = mgr.Start(runCtx)
		}()
		if !mgr.GetCache().WaitForCacheSync(runCtx) {
			cancel()
			<-done
			t.Fatal("gc/budget manager cache failed to sync")
		}
		return func() {
			cancel()
			<-done
		}
	}

	stop1 := startMgr()
	stopped1 := false
	t.Cleanup(func() {
		if !stopped1 {
			stop1()
		}
	})

	v5CreateReadyNode(t, "v5-gc-n1", suite, "az-1", nil, nil)
	v5CreateReadyNode(t, "v5-gc-n2", suite, "az-1", nil, nil)

	// 1. Teardown / GC (B39): Create report -> enters Diagnosing with Job + suspected taint -> delete report mid-flight ->
	// verify owned diagnostic Job deleted (no orphan), suspected taint cleared, report removed cleanly.
	delRep := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "v5-gc-del-rep"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "v5-gc-n1",
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "NCCLTimeout",
		},
	}
	if err := k8sClient.Create(context.Background(), delRep); err != nil {
		t.Fatal(err)
	}
	var delJobName string
	waitUntil(t, 15*time.Second, "delRep enters Diagnosing with finalizer, Job, and suspected taint", func() bool {
		var r nhv1alpha1.NodeReport
		var n corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: delRep.Name}, &r); err != nil {
			return false
		}
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-gc-n1"}, &n); err != nil {
			return false
		}
		if r.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing && r.Status.DiagnosticJob != "" &&
			controllerutil.ContainsFinalizer(&r, nodehealth.ReportFinalizer) &&
			nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) {
			delJobName = r.Status.DiagnosticJob[len(diagNS)+1:]
			return true
		}
		return false
	})

	if err := k8sClient.Delete(context.Background(), delRep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "deleted report cleans up diagnostic Job, suspected taint, and finalizer", func() bool {
		var r nhv1alpha1.NodeReport
		var j batchv1.Job
		var n corev1.Node
		repGone := apierrors.IsNotFound(k8sClient.Get(context.Background(), types.NamespacedName{Name: delRep.Name}, &r))
		jobGone := apierrors.IsNotFound(k8sClient.Get(context.Background(), types.NamespacedName{Namespace: diagNS, Name: delJobName}, &j))
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-gc-n1"}, &n); err != nil {
			return false
		}
		return repGone && jobGone && !nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey)
	})

	// 2. L3 failure escalation budget enforcement (B40) + process restart recovery mid-Diagnosing:
	// Start diagnosis on v5-gc-n1, stop manager, simulate operator removing suspected taint AND v5-gc-n2 taking the 1/1
	// unhealthy budget slot, complete diagnostic Job as failed, then restart manager -> MUST block on budget (not bypass)!
	b40Rep := &nhv1alpha1.NodeReport{
		ObjectMeta: metav1.ObjectMeta{Name: "v5-b40-e2e-rep"},
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: "v5-gc-n1",
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "SlowNode",
		},
	}
	if err := k8sClient.Create(context.Background(), b40Rep); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), b40Rep) })

	var b40JobName string
	waitUntil(t, 15*time.Second, "b40Rep enters Diagnosing", func() bool {
		var r nhv1alpha1.NodeReport
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: b40Rep.Name}, &r); err != nil {
			return false
		}
		if r.Status.Phase == nhv1alpha1.ReportPhaseDiagnosing && r.Status.DiagnosticJob != "" {
			b40JobName = r.Status.DiagnosticJob[len(diagNS)+1:]
			return true
		}
		return false
	})

	// Stop manager while diagnostic Job is active.
	stop1()
	stopped1 = true

	// Simulate operator removing suspected taint from v5-gc-n1, and v5-gc-n2 consuming the 1/1 unhealthy budget.
	var n1, n2 corev1.Node
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-gc-n1"}, &n1); err != nil {
		t.Fatal(err)
	}
	nodehealth.RemoveTaint(&n1, nodehealth.DefaultSuspectedTaintKey)
	if err := k8sClient.Update(context.Background(), &n1); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-gc-n2"}, &n2); err != nil {
		t.Fatal(err)
	}
	nodehealth.EnsureTaint(&n2, nodehealth.DefaultUnhealthyTaintKey, nodehealth.TaintValueTrue)
	if err := k8sClient.Update(context.Background(), &n2); err != nil {
		t.Fatal(err)
	}

	// Mark the diagnostic Job as failed with a terminated pod so diagnosis counts as executed.
	failPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: diagNS,
			Name:      b40JobName + "-pod",
			Labels: map[string]string{
				"job-name":                b40JobName,
				nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:      "v5-gc-n1",
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "diagnostic", Image: "busybox:1.36"}},
		},
	}
	if err := k8sClient.Create(context.Background(), failPod); err != nil {
		t.Fatal(err)
	}
	nowMeta := metav1.Now()
	failPod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: "diagnostic",
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode:  1,
					Reason:    "Error",
					StartedAt: nowMeta,
				},
			},
		}},
	}
	if err := k8sClient.Status().Update(context.Background(), failPod); err != nil {
		t.Fatal(err)
	}
	v5CompleteDiagJob(t, diagNS, b40JobName, false)

	// Restart fresh manager: must pick up finished failed Job, hit budget limit (BlockedByBudget), NOT taint v5-gc-n1!
	stop2 := startMgr()
	defer stop2()

	waitUntil(t, 15*time.Second, "restarted manager blocks L3 failure escalation on full budget", func() bool {
		var r nhv1alpha1.NodeReport
		var cur corev1.Node
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: b40Rep.Name}, &r); err != nil {
			return false
		}
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "v5-gc-n1"}, &cur); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseBlockedByBudget &&
			!nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})
}
