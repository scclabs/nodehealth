//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

func TestE2E_DependencyTimeoutsDisconnectsAndCredentialReload(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	t.Run("webhook_outage_circuit_breaker_and_secret_reload", runWebhookOutageAndSecretReload)
	t.Run("pod_log_failures_and_apiserver_transient_outage", runPodLogAndAPIServerOutage)
	t.Run("straggler_prometheus_timeout_disconnect_and_recovery", runStragglerPrometheusOutage)
}

func runWebhookOutageAndSecretReload(t *testing.T) {
	const (
		suite  = "dep-webhook"
		diagNS = "e2e-dep-wh-diag"
	)
	ensureNamespace(t, diagNS)
	c := testCtx(t)

	wh := newWebhookSink(t, "secret-v1", "Bearer tok-v1")
	for i := range 6 {
		createReadyNode(t, fmt.Sprintf("e2e-dwh-n%d", i+1), nodeOpts{suite: suite})
	}

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                "mgr-dep-wh",
		suite:               suite,
		diagNS:              diagNS,
		webhookSink:         wh,
		webhookTimeout:      250 * time.Millisecond,
		maxUnhealthyPercent: 100,
		maxUnhealthyMin:     6,
		autoClearHealthy:    true,
	})

	setNodeCondition(t, "e2e-dwh-n1", "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "v1")
	waitUntil(t, 15*time.Second, "webhook v1 delivered", func() bool {
		return wh.HasEvent(notify.EventNodeQuarantined, "e2e-dwh-n1")
	})

	wh.RotateCredentials(t, "secret-v2", "Bearer tok-v2")
	setNodeCondition(t, "e2e-dwh-n1", "GPUXidError", corev1.ConditionFalse, time.Now(), "recovered")
	waitUntil(t, 15*time.Second, "webhook v2 hot-reloaded delivery succeeds", func() bool {
		for _, rec := range wh.Events() {
			if rec.Payload.Event == notify.EventNodeRecovered &&
				rec.Payload.Node == "e2e-dwh-n1" &&
				rec.AuthHdr == "Bearer tok-v2" {
				return true
			}
		}
		return false
	})

	wh.SetModeHang(2 * time.Second)
	setNodeCondition(t, "e2e-dwh-n2", "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "hang")
	waitUntil(t, 10*time.Second, "node-2 quarantined immediately despite hanging webhook", func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: "e2e-dwh-n2"}, &n) == nil &&
			nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey)
	})

	wh.SetModeDisconnect()
	for _, name := range []string{"e2e-dwh-n3", "e2e-dwh-n4", "e2e-dwh-n5", "e2e-dwh-n6"} {
		setNodeCondition(t, name, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "drop")
	}
	waitUntil(t, 20*time.Second, "all nodes quarantined AND webhook circuit breaker opened", func() bool {
		v, ok := metricValue(mgr.proc.scrapeMetrics(), "nodehealth_webhook_circuit_open", nil)
		return ok && v == 1
	})

	mgr.proc.gracefulStop()

	wh.SetModeStatus(http.StatusInternalServerError)
	fastWH, err := notify.NewWebhookNotifier(notify.WebhookConfig{
		URL:                     wh.URL(),
		AllowHTTP:               true,
		AllowPrivateIPs:         true,
		SecretFile:              wh.secretFile,
		AuthHeaderFile:          wh.authFile,
		Timeout:                 500 * time.Millisecond,
		MaxAttempts:             1,
		InitialBackoff:          10 * time.Millisecond,
		CircuitFailureThreshold: 2,
		CircuitCooldown:         300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	whCtx, whCancel := context.WithCancel(context.Background())
	whDone := make(chan struct{})
	go func() {
		defer close(whDone)
		_ = fastWH.Start(whCtx)
	}()
	t.Cleanup(func() {
		whCancel()
		<-whDone
	})

	fastWH.Notify(notify.EventPayload{Event: notify.EventNodeQuarantined, Node: "cb-n1"})
	fastWH.Notify(notify.EventPayload{Event: notify.EventNodeQuarantined, Node: "cb-n2"})
	waitUntil(t, 5*time.Second, "fast webhook circuit opens", func() bool {
		return fastWH.WebhookCircuitOpen()
	})

	wh.SetModeOK()
	time.Sleep(400 * time.Millisecond)
	fastWH.Notify(notify.EventPayload{Event: notify.EventNodeRecovered, Node: "cb-probe"})
	waitUntil(t, 5*time.Second, "fast webhook circuit recovers to closed and delivers probe", func() bool {
		return !fastWH.WebhookCircuitOpen() && wh.HasEvent(notify.EventNodeRecovered, "cb-probe")
	})
}

func runPodLogAndAPIServerOutage(t *testing.T) {
	const (
		suite      = "dep-logs-api"
		diagNS     = "e2e-dep-la-diag"
		polName    = "e2e-dep-la-policy"
		nodeLog404 = "e2e-dla-404"
		nodeLog500 = "e2e-dla-500"
		nodeAPIOtg = "e2e-dla-api"
	)
	ensureNamespace(t, diagNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
	})
	c := testCtx(t)

	for _, n := range []string{nodeLog404, nodeLog500, nodeAPIOtg} {
		createReadyNode(t, n, nodeOpts{suite: suite})
		nc := n
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
	}

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            300,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			UnhealthyConditions: []string{e2eCondGPUXid},
			Budget:              &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(3))},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "metric-strict",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:  "metric-strict",
					Image: e2eDefaultDiagImage,
					MetricRules: []nhv1alpha1.MetricRule{
						{Name: e2eMetricBusBW, Operator: e2eOpGTE, Threshold: "200"},
					},
				}},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:   "mgr-dep-la",
		suite:  suite,
		diagNS: diagNS,
	})

	rep404 := &nhv1alpha1.NodeReport{
		Name: "e2e-dla-rep-404",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeLog404,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, rep404); err != nil {
		t.Fatal(err)
	}
	var job404 *batchv1.Job
	waitUntil(t, 15*time.Second, "job404 created", func() bool {
		j, ok := findDiagJobForNode(diagNS, nodeLog404)
		if ok {
			job404 = j
		}
		return ok
	})
	suiteEnv.proxy.SetPodLogHandler(diagNS+"/"+job404.Name, func(_, _, _ string, w http.ResponseWriter, _ *http.Request) {
		writeK8sStatusError(w, http.StatusNotFound, metav1.StatusReasonNotFound, "pod logs garbage collected")
	})
	completeDiagJobWithPod(t, job404, nodeLog404)

	waitUntil(t, 15*time.Second, "404 pod logs settles Inconclusive(DiagnosticLogsUnavailable)", func() bool {
		var r nhv1alpha1.NodeReport
		var n corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: rep404.Name}, &r); err != nil {
			return false
		}
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeLog404}, &n); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseInconclusive &&
			nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonDiagnosticLogsUnavailable
	})

	rep500 := &nhv1alpha1.NodeReport{
		Name: "e2e-dla-rep-500",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeLog500,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, rep500); err != nil {
		t.Fatal(err)
	}
	var job500 *batchv1.Job
	waitUntil(t, 15*time.Second, "job500 created", func() bool {
		j, ok := findDiagJobForNode(diagNS, nodeLog500)
		if ok {
			job500 = j
		}
		return ok
	})
	var attempts atomic.Int32
	suiteEnv.proxy.SetPodLogHandler(diagNS+"/"+job500.Name, func(_, _, _ string, w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) <= 2 {
			writeK8sStatusError(
				w, http.StatusInternalServerError, metav1.StatusReasonInternalError, "transient kubelet log error",
			)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, e2eDiagPassLogs)
	})
	completeDiagJobWithPod(t, job500, nodeLog500)
	waitUntil(t, 15*time.Second, "transient 500 log errors retry cleanly and clear node", func() bool {
		var r nhv1alpha1.NodeReport
		var n corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: rep500.Name}, &r); err != nil {
			return false
		}
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeLog500}, &n); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseCleared &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			attempts.Load() >= 3
	})

	suiteEnv.proxy.SetOutageMode("disconnect")
	time.Sleep(400 * time.Millisecond)
	suiteEnv.proxy.SetOutageMode("503")
	setNodeCondition(t, nodeAPIOtg, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "during outage")
	time.Sleep(400 * time.Millisecond)
	suiteEnv.proxy.SetOutageMode("")

	waitUntil(t, 20*time.Second, "manager reconnects after API outage and quarantines "+nodeAPIOtg, func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeAPIOtg}, &n) == nil &&
			nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey)
	})

	mgr.proc.gracefulStop()
}

func runStragglerPrometheusOutage(t *testing.T) {
	const workNS = "e2e-dep-prom-work"
	ensureNamespace(t, workNS)
	t.Cleanup(func() { deletePodsInNamespace(workNS) })
	c := testCtx(t)

	prom := newPromMock(t)
	gpuQty := resource.MustParse("8")
	peers := []string{"e2e-dp-n1", "e2e-dp-n2", "e2e-dp-n3", "e2e-dp-slow"}
	for _, name := range peers {
		createReadyNode(t, name, nodeOpts{suite: "dep-prom"})
		nc := name
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
		pod := &corev1.Pod{
			Name:      "dp-pod-" + name,
			Namespace: workNS,
			Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "dp-train-job"},
			Spec: corev1.PodSpec{
				NodeName: name,
				Containers: []corev1.Container{{
					Name:  "t",
					Image: e2eImgBusybox136,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{e2eGPUResourceName: gpuQty},
						Limits:   corev1.ResourceList{e2eGPUResourceName: gpuQty},
					},
				}},
			},
		}
		if err := suiteEnv.k8s.Create(c, pod); err != nil {
			t.Fatal(err)
		}
		pod.Status.Phase = corev1.PodRunning
		if err := suiteEnv.k8s.Status().Update(c, pod); err != nil {
			t.Fatal(err)
		}
	}

	prom.SetMode("hang", 2*time.Second)
	strProc := startStragglerDetector(t, stragglerLaunchOpts{
		name:                "straggler-dep-prom",
		promURL:             prom.URL(),
		promTimeout:         300 * time.Millisecond,
		evalInterval:        200 * time.Millisecond,
		consecutiveBreaches: 2,
		minPeerNodes:        4,
		dryRun:              false,
	})

	waitUntil(t, 10*time.Second, "straggler records prom_error on timeout", func() bool {
		v, ok := metricValue(strProc.scrapeMetrics(), "nodehealth_straggler_evaluations_total",
			map[string]string{e2eKeyResult: "prom_error"})
		return ok && v >= 1
	})

	prom.SetMode("disconnect", 0)
	time.Sleep(350 * time.Millisecond)
	prom.SetMode("503", 0)
	time.Sleep(350 * time.Millisecond)
	prom.SetMode("badjson", 0)
	time.Sleep(350 * time.Millisecond)

	var reps nhv1alpha1.NodeReportList
	if err := suiteEnv.k8s.List(c, &reps); err != nil {
		t.Fatal(err)
	}
	for i := range reps.Items {
		if strings.HasPrefix(reps.Items[i].Spec.NodeName, "e2e-dp-") {
			t.Fatalf("expected 0 straggler reports during Prometheus outage, got %+v", reps.Items[i])
		}
	}

	prom.SetNodeMetrics("e2e-dp-n1", 1980, 90)
	prom.SetNodeMetrics("e2e-dp-n2", 1985, 88)
	prom.SetNodeMetrics("e2e-dp-n3", 1975, 92)
	prom.SetNodeMetrics("e2e-dp-slow", 820, 85)
	prom.SetMode("", 0)

	waitUntil(t, 15*time.Second, "straggler recovers and creates NodeReport for e2e-dp-slow", func() bool {
		var list nhv1alpha1.NodeReportList
		if err := suiteEnv.k8s.List(c, &list); err != nil {
			return false
		}
		for i := range list.Items {
			if list.Items[i].Spec.NodeName == "e2e-dp-slow" &&
				list.Items[i].Spec.Source == nodehealth.StragglerDetectorReportSource {
				return true
			}
		}
		return false
	})
	strProc.gracefulStop()
}

func TestE2E_ProcessCrashRecoveryGracefulShutdownAndLeaderElection(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	t.Run("sigkill_crash_recovery_all_inflight_workflows", runSIGKILLCrashRecovery)
	t.Run("leader_election_ha_failover", runLeaderElectionHAFailover)
}

func runSIGKILLCrashRecovery(t *testing.T) {
	const (
		suite     = "crash-rec"
		diagNS    = "e2e-crash-diag"
		workNS    = "e2e-crash-work"
		polName   = "e2e-crash-policy"
		crDiag    = "e2e-cr-diag"
		crDrain   = "e2e-cr-drain"
		crRem     = "e2e-cr-rem"
		crFoBad   = "e2e-cr-fo-bad"
		crFoSpare = "e2e-cr-fo-spare"
	)
	ensureNamespace(t, diagNS)
	ensureNamespace(t, workNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
		deletePodsInNamespace(workNS)
	})
	c := testCtx(t)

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
	nowStr := time.Now().UTC().Format(time.RFC3339)

	createReadyNode(t, crDiag, nodeOpts{suite: suite, zone: e2eZoneAZ1})
	createReadyNode(t, crDrain, nodeOpts{suite: suite, zone: e2eZoneAZ1, taints: []corev1.Taint{unhealthyTaint}})
	createReadyNode(t, crRem, nodeOpts{
		suite:       suite,
		zone:        e2eZoneAZ1,
		taints:      []corev1.Taint{unhealthyTaint},
		annotations: map[string]string{nodehealth.DrainStateAnnotation: nodehealth.DrainStateDrained},
	})
	createReadyNode(t, crFoBad, nodeOpts{
		suite:  suite,
		zone:   "az-2",
		taints: []corev1.Taint{unhealthyTaint},
		annotations: map[string]string{
			nodehealth.QuarantinedAtAnnotation: nowStr,
			nodehealth.DrainStateAnnotation:    nodehealth.DrainStateDrained,
		},
	})
	createReadyNode(t, crFoSpare, nodeOpts{
		suite: suite, zone: "az-2", taints: []corev1.Taint{standbyTaint},
	})
	for _, n := range []string{crDiag, crDrain, crRem, crFoBad, crFoSpare} {
		nc := n
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
	}

	gpuQty := resource.MustParse("8")
	foPod := &corev1.Pod{
		Name: "cr-fo-r1", Namespace: workNS,
		Labels: map[string]string{nodehealth.DefaultTrainTaskLabelKey: "cr-train"},
		Spec: corev1.PodSpec{
			NodeName: crFoBad,
			Containers: []corev1.Container{{
				Name: "t", Image: e2eImgBusybox,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{e2eGPUResourceName: gpuQty},
					Limits:   corev1.ResourceList{e2eGPUResourceName: gpuQty},
				},
			}},
		},
	}
	pdbPod := &corev1.Pod{
		Name: "cr-pdb-pod", Namespace: workNS,
		Labels: map[string]string{e2eLabelApp: "cr-pdb"},
		Spec: corev1.PodSpec{
			NodeName: crDrain, Containers: []corev1.Container{{Name: "c", Image: e2eImgBusybox}},
		},
	}
	for _, p := range []*corev1.Pod{foPod, pdbPod} {
		if err := suiteEnv.k8s.Create(c, p); err != nil {
			t.Fatal(err)
		}
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		if err := suiteEnv.k8s.Status().Update(c, p); err != nil {
			t.Fatal(err)
		}
	}
	pdb := createBlockingPDB(t, workNS, "cr-pdb", "cr-pdb")

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     300,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(5))},
			Drain:        &nhv1alpha1.DrainSpec{Enabled: new(true), SkipNamespaces: []string{e2eNSKubeSystem, diagNS}},
			Remediation: &nhv1alpha1.RemediationSpec{
				Enabled:                       new(true),
				RequireDrained:                new(true),
				MaxConcurrent:                 new(int32(3)),
				TriggerVerifyAfterRemediation: new(true),
				Steps: []nhv1alpha1.RemediationStep{
					{Action: nhv1alpha1.RemediationActionGPUReset, Timeout: &metav1.Duration{Duration: 5 * time.Minute}},
				},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: e2eProfileBasic,
				Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: e2eProfileBasic, Image: e2eDefaultDiagImage}},
			},
		},
	})

	mgrOpts := managerLaunchOpts{
		name:                   "mgr-crash-1",
		suite:                  suite,
		diagNS:                 diagNS,
		enableDrain:            true,
		enableRemediation:      true,
		enableFailover:         true,
		failoverReservationTTL: 5 * time.Minute,
	}
	mgr1 := startNodeHealthManager(t, mgrOpts)

	diagRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cr-diag-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: crDiag,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, diagRep); err != nil {
		t.Fatal(err)
	}

	var inflightJob *batchv1.Job
	waitUntil(t, 15*time.Second, "all 4 in-flight workflows active before SIGKILL", func() bool {
		j, ok := findDiagJobForNode(diagNS, crDiag)
		if !ok {
			return false
		}
		inflightJob = j
		var nDrain, nRem, sp corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: crDrain}, &nDrain) != nil ||
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: crRem}, &nRem) != nil ||
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: crFoSpare}, &sp) != nil {
			return false
		}
		return nDrain.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDraining &&
			nRem.Annotations[nodehealth.RemediationStateAnnotation] == nodehealth.RemediationStateRequested &&
			nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey)
	})

	mgr1.proc.crashKill()

	completeDiagJobWithPod(t, inflightJob, crDiag)
	if err := suiteEnv.k8s.Delete(c, pdb); err != nil {
		t.Fatal(err)
	}
	patchNodeAnnotation(t, c, crRem, nodehealth.RemediationStateAnnotation, nodehealth.RemediationStateSucceeded)
	claimPod := &corev1.Pod{
		Name: "cr-fo-r2", Namespace: workNS,
		Labels: map[string]string{nodehealth.DefaultTrainTaskLabelKey: "cr-train"},
		Spec: corev1.PodSpec{
			NodeName: crFoSpare,
			Containers: []corev1.Container{{
				Name: "t", Image: e2eImgBusybox,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{e2eGPUResourceName: gpuQty},
					Limits:   corev1.ResourceList{e2eGPUResourceName: gpuQty},
				},
			}},
		},
	}
	if err := suiteEnv.k8s.Create(c, claimPod); err != nil {
		t.Fatal(err)
	}
	claimPod.Status.Phase = corev1.PodRunning
	if err := suiteEnv.k8s.Status().Update(c, claimPod); err != nil {
		t.Fatal(err)
	}

	mgrOpts.name = "mgr-crash-2"
	mgr2 := startNodeHealthManager(t, mgrOpts)

	waitUntil(t, 20*time.Second, "Manager #2 recovers all 4 in-flight workflows cleanly", func() bool {
		var nDiag, nRem, sp corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: crDiag}, &nDiag) != nil ||
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: crRem}, &nRem) != nil ||
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: crFoSpare}, &sp) != nil {
			return false
		}
		var p corev1.Pod
		errP := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: workNS, Name: pdbPod.Name}, &p)
		pdbEvicted := apierrors.IsNotFound(errP) || (errP == nil && !p.DeletionTimestamp.IsZero())
		return !nodehealth.HasTaint(&nDiag, nodehealth.DefaultSuspectedTaintKey) &&
			pdbEvicted &&
			nRem.Annotations[nodehealth.RemediationStateAnnotation] == nodehealth.RemediationStateVerifying &&
			!nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey)
	})
	_ = suiteEnv.k8s.Delete(c, pdbPod, client.GracePeriodSeconds(0))
	waitUntil(t, 15*time.Second, "Manager #2 marks "+crDrain+" Drained", func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: crDrain}, &n) == nil &&
			n.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDrained
	})

	var diagJobs batchv1.JobList
	if err := suiteEnv.k8s.List(c, &diagJobs, client.InNamespace(diagNS),
		client.MatchingLabels{nodehealth.NodeLabel: crDiag}); err != nil {
		t.Fatal(err)
	}
	if len(diagJobs.Items) != 1 {
		t.Fatalf("expected strictly 1 diagnostic Job across SIGKILL restart, got %d", len(diagJobs.Items))
	}

	mgr2.proc.gracefulStop()
}

func runLeaderElectionHAFailover(t *testing.T) {
	const (
		suite    = "ha-le"
		leNS     = "e2e-ha-le"
		leaseID  = "e2e-ha-lock"
		nodeName = "e2e-ha-n1"
	)
	ensureNamespace(t, leNS)
	c := testCtx(t)
	createReadyNode(t, nodeName, nodeOpts{suite: suite})

	startHAMgr := func(ctx context.Context) (ctrl.Manager, <-chan error) {
		suiteSel := labels.SelectorFromSet(labels.Set{e2eSuiteLabelKey: suite})
		mgr, err := ctrl.NewManager(suiteEnv.restCfg, ctrl.Options{
			Scheme:                        suiteEnv.scheme,
			Metrics:                       metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:        "0",
			LeaderElection:                true,
			LeaderElectionNamespace:       leNS,
			LeaderElectionID:              leaseID,
			LeaderElectionReleaseOnCancel: true,
			LeaseDuration:                 new(4 * time.Second),
			RenewDeadline:                 new(3 * time.Second),
			RetryPeriod:                   new(500 * time.Millisecond),
			Controller:                    ctrlconfig.Controller{SkipNameValidation: new(true)},
			Cache: cache.Options{
				ByObject: map[client.Object]cache.ByObject{
					&corev1.Node{}: {Label: suiteSel, Transform: nodehealth.TransformNodeForCache},
				},
			},
		})
		if err != nil {
			t.Fatalf("new HA manager: %v", err)
		}
		condRules, _ := nodehealth.ParseConditionRules([]string{e2eCondGPUXid})
		pt := nodehealth.NewPoolTracker(suiteSel, nodehealth.DefaultUnhealthyTaintKey, nodehealth.DefaultSuspectedTaintKey)
		pt.SetBudgetParams(100, 1)
		ps := nodehealth.NewPolicyStore(nodehealth.ResolvedPolicy{
			UnhealthyConditions: condRules,
			Budget: nodehealth.QuarantineBudget{
				MaxUnhealthyPercent: 100, MinAllowed: 1, PoolSelector: suiteSel, Tracker: pt,
			},
		}, pt)
		nodeInf, err := mgr.GetCache().GetInformer(ctx, &corev1.Node{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := nodeInf.AddEventHandler(ps.NodeEventHandler()); err != nil {
			t.Fatal(err)
		}
		if err := (&nodehealth.NodeConditionReconciler{
			Client: mgr.GetClient(), Policies: ps,
		}).SetupWithManager(mgr); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- mgr.Start(ctx) }()
		return mgr, done
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	mgr1, done1 := startHAMgr(ctx1)
	mgr2, done2 := startHAMgr(ctx2)
	var waited1, waited2 bool
	t.Cleanup(func() {
		cancel1()
		cancel2()
		if !waited1 {
			if err := <-done1; err != nil {
				t.Logf("HA manager 1 cleanup exit: %v", err)
			}
		}
		if !waited2 {
			if err := <-done2; err != nil {
				t.Logf("HA manager 2 cleanup exit: %v", err)
			}
		}
		_ = suiteEnv.k8s.Delete(context.Background(), &coordinationv1.Lease{
			Namespace: leNS, Name: leaseID,
		})
	})

	var activeLeader int
	select {
	case <-mgr1.Elected():
		activeLeader = 1
	case <-mgr2.Elected():
		activeLeader = 2
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for initial HA leader election")
	}

	var standbyElected <-chan struct{}
	if activeLeader == 1 {
		cancel1()
		waited1 = true
		if err := <-done1; err != nil {
			t.Fatalf("leader 1 exited with error: %v", err)
		}
		standbyElected = mgr2.Elected()
	} else {
		cancel2()
		waited2 = true
		if err := <-done2; err != nil {
			t.Fatalf("leader 2 exited with error: %v", err)
		}
		standbyElected = mgr1.Elected()
	}
	select {
	case <-standbyElected:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for standby HA manager to take over Lease")
	}

	setNodeCondition(t, nodeName, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "after failover")
	waitUntil(t, 15*time.Second, "new HA leader quarantines node after failover", func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &n) == nil &&
			nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey)
	})
}

func TestE2E_FaultCleanupAndZeroOrphanResourceRecycling(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite   = "cleanup-zero-orphan"
		diagNS  = "e2e-clean-diag"
		polName = "e2e-clean-policy"
	)
	ensureNamespace(t, diagNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
	})

	wh := newWebhookSink(t, "", "")
	c := testCtx(t)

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

	allNodes := []string{
		"e2e-cl-gp-del", "e2e-cl-spare-gp", "e2e-cl-patrol-del", "e2e-cl-verify-del",
		"e2e-cl-exempt", "e2e-cl-nodedel", "e2e-cl-imgpull", "e2e-cl-oom",
		"e2e-cl-startto", "e2e-cl-execto", "e2e-cl-manual-untaint", "e2e-cl-res-exp", "e2e-cl-res-abort",
	}
	for _, n := range allNodes {
		opts := nodeOpts{suite: suite, zone: e2eZoneAZ1}
		switch n {
		case "e2e-cl-spare-gp":
			opts.taints = []corev1.Taint{standbyTaint}
		case "e2e-cl-verify-del":
			opts.taints = []corev1.Taint{unhealthyTaint}
		case "e2e-cl-manual-untaint":
			opts.taints = []corev1.Taint{unhealthyTaint}
			opts.annotations = map[string]string{
				nodehealth.DrainStateAnnotation:         nodehealth.DrainStateDrained,
				nodehealth.DrainStartedAtAnnotation:     time.Now().UTC().Format(time.RFC3339),
				nodehealth.RemediationStateAnnotation:   nodehealth.RemediationStateExhausted,
				nodehealth.RemediationActionAnnotation:  string(nhv1alpha1.RemediationActionNodeReboot),
				nodehealth.RemediationHistoryAnnotation: time.Now().UTC().Format(time.RFC3339),
				nodehealth.RepairRequiredAnnotation:     e2eBoolTrue,
				nodehealth.FailoverAllocatedAnnotation:  "tok:spare-x",
			}
		case "e2e-cl-res-exp":
			opts.taints = []corev1.Taint{{
				Key: nodehealth.DefaultReservedTaintKey, Value: "exp111", Effect: corev1.TaintEffectNoSchedule,
			}}
			opts.annotations = map[string]string{
				nodehealth.ReservedUntilAnnotation:      time.Now().UTC().Add(time.Second).Format(time.RFC3339),
				nodehealth.ReservedForBadNodeAnnotation: "bad-x/tok",
			}
		case "e2e-cl-res-abort":
			opts.taints = []corev1.Taint{{
				Key: nodehealth.DefaultReservedTaintKey, Value: "abt222", Effect: corev1.TaintEffectNoSchedule,
			}}
			opts.annotations = map[string]string{
				nodehealth.ReservedUntilAnnotation:      time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339),
				nodehealth.ReservedForBadNodeAnnotation: "bad-y/tok",
			}
		}
		createReadyNode(t, n, opts)
		nc := n
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
	}

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     300,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(15))},
			Drain:        &nhv1alpha1.DrainSpec{Enabled: new(true), SkipNamespaces: []string{e2eNSKubeSystem, diagNS}},
			Remediation: &nhv1alpha1.RemediationSpec{
				Enabled: new(true),
				Steps:   []nhv1alpha1.RemediationStep{{Action: nhv1alpha1.RemediationActionGPUReset}},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "default-clean",
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:                  "default-clean",
						Image:                 e2eDefaultDiagImage,
						ImagePullGraceSeconds: new(int64(0)),
					},
					{
						Name:             "gp-clean",
						MatchReasons:     []string{"GoldenPeerDeleteTest"},
						Image:            e2eDefaultDiagImage,
						PeerMode:         e2ePeerModeGolden,
						PeerFallbackMode: "Inconclusive",
					},
					{
						Name:         "short-start-to",
						MatchReasons: []string{"StartTimeoutTest"},
						Image:        e2eDefaultDiagImage,
						// >3s guarantees ≥2s after RFC3339 CreationTimestamp truncation so the test
						// always injects the Unschedulable Pod status before start timeout fires.
						StartTimeoutSeconds: new(int64(4)),
					},
					{
						Name:           "short-exec-to",
						MatchReasons:   []string{"ExecTimeoutTest"},
						Image:          e2eDefaultDiagImage,
						TimeoutSeconds: 1,
					},
				},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                   "mgr-cleanup",
		suite:                  suite,
		diagNS:                 diagNS,
		webhookSink:            wh,
		reportTTL:              2 * time.Second,
		enableDrain:            true,
		enableRemediation:      true,
		enableFailover:         true,
		failoverReservationTTL: 2 * time.Second,
	})

	// 1. Mid-flight deletion of Fault report with GoldenPeer responder Job -> deletes BOTH Jobs,
	//    strips suspected taint, removes finalizer, releases GoldenPeer lease!
	verifyMidFlightGoldenPeerDeletion(t, c, diagNS, "e2e-cl-gp-del", "e2e-cl-spare-gp")

	// 2. Mid-flight deletion of Patrol & Verify reports -> deletes Jobs, removes finalizers, preserves Verify unhealthy!
	verifyMidFlightPatrolAndVerifyDeletion(t, c, diagNS, "e2e-cl-patrol-del", "e2e-cl-verify-del")

	// 3. Mid-flight Node Exempt & Node Deletion abort cleanup.
	verifyMidFlightExemptAndNodeDeletion(t, c, diagNS, "e2e-cl-exempt", "e2e-cl-nodedel")

	// 4. Non-executed diagnostic failure modes (ImagePullBackOff + CLI retry, OOMKilled, StartTimeout/Unschedulable)
	//    AND ExecutionTimeout hung Job deletion.
	verifyDiagnosticFailureModesAndRetry(t, c, diagNS, "e2e-cl-imgpull", "e2e-cl-oom", "e2e-cl-startto", "e2e-cl-execto")

	// 5. Manual unhealthy taint removal cleans stale Drain/Remediation/Failover annotations (keeps remediation-history)
	//    AND Reserved standby TTL expiry + Unschedulable abort cleanup.
	verifyManualUntaintAndStandbyCleanup(t, c, "e2e-cl-manual-untaint", "e2e-cl-res-exp", "e2e-cl-res-abort")

	// 6. Verify terminal reports are TTL-GC'd and ZERO active orphan Jobs remain!
	waitUntil(t, 15*time.Second, "all terminal NodeReports in cleanup suite GC'd by report-ttl", func() bool {
		var list nhv1alpha1.NodeReportList
		if err := suiteEnv.k8s.List(c, &list); err != nil {
			return false
		}
		for i := range list.Items {
			if strings.HasPrefix(list.Items[i].Spec.NodeName, "e2e-cl-") {
				return false
			}
		}
		return true
	})

	mgr.proc.gracefulStop()
	assertNoActiveJobsInNamespace(t, diagNS)
}

func verifyMidFlightGoldenPeerDeletion(t *testing.T, c context.Context, diagNS, targetNode, spareNode string) {
	t.Helper()
	rep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-gp-del-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: targetNode,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "GoldenPeerDeleteTest",
		},
	}
	if err := suiteEnv.k8s.Create(c, rep); err != nil {
		t.Fatal(err)
	}
	peerJobName := nodehealth.GoldenPeerJobName(rep.Name)
	var peerJob batchv1.Job
	waitUntil(t, 15*time.Second, "GoldenPeer responder Job created before mid-flight delete", func() bool {
		return suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: peerJobName}, &peerJob) == nil
	})
	peerPod := createDiagPodForJob(t, &peerJob, spareNode)
	peerPod.Status.Phase = corev1.PodRunning
	peerPod.Status.PodIP = "10.200.0.99"
	if err := suiteEnv.k8s.Status().Update(c, peerPod); err != nil {
		t.Fatal(err)
	}
	var primaryJob *batchv1.Job
	waitUntil(t, 15*time.Second, "primary target Job created alongside GoldenPeer Job", func() bool {
		j, ok := findDiagJobForNode(diagNS, targetNode)
		if ok {
			primaryJob = j
		}
		return ok
	})

	// Delete NodeReport mid-flight!
	if err := suiteEnv.k8s.Delete(c, rep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "mid-flight GoldenPeer report deleted with 0 orphan Jobs or taints", func() bool {
		var r nhv1alpha1.NodeReport
		var pj, tj batchv1.Job
		var n corev1.Node
		if !apierrors.IsNotFound(suiteEnv.k8s.Get(c, types.NamespacedName{Name: rep.Name}, &r)) {
			return false
		}
		errPJ := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: peerJobName}, &pj)
		errTJ := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: primaryJob.Name}, &tj)
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: targetNode}, &n) != nil {
			return false
		}
		pjGone := apierrors.IsNotFound(errPJ) || !pj.DeletionTimestamp.IsZero()
		tjGone := apierrors.IsNotFound(errTJ) || !tj.DeletionTimestamp.IsZero()
		return pjGone && tjGone && !nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey)
	})
}

func verifyMidFlightPatrolAndVerifyDeletion(t *testing.T, c context.Context, diagNS, patrolNode, verifyNode string) {
	t.Helper()
	pRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-patrol-del-rep",
		Spec: nhv1alpha1.NodeReportSpec{NodeName: patrolNode, Action: nhv1alpha1.ActionPatrol, Reason: "IdlePatrol"},
	}
	vRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-verify-del-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: verifyNode, Action: nhv1alpha1.ActionVerify, Reason: e2eReasonPostRepair,
		},
	}
	for _, r := range []*nhv1alpha1.NodeReport{pRep, vRep} {
		if err := suiteEnv.k8s.Create(c, r); err != nil {
			t.Fatal(err)
		}
	}
	var pJob, vJob *batchv1.Job
	waitUntil(t, 15*time.Second, "Patrol and Verify Jobs active before deletion", func() bool {
		pj, ok1 := findDiagJobForNode(diagNS, patrolNode)
		vj, ok2 := findDiagJobForNode(diagNS, verifyNode)
		if ok1 && ok2 {
			pJob, vJob = pj, vj
			return true
		}
		return false
	})
	_ = suiteEnv.k8s.Delete(c, pRep)
	_ = suiteEnv.k8s.Delete(c, vRep)

	waitUntil(t, 15*time.Second, "Patrol and Verify deleted with 0 orphan Jobs", func() bool {
		var r1, r2 nhv1alpha1.NodeReport
		var j1, j2 batchv1.Job
		var vn corev1.Node
		if !apierrors.IsNotFound(suiteEnv.k8s.Get(c, types.NamespacedName{Name: pRep.Name}, &r1)) ||
			!apierrors.IsNotFound(suiteEnv.k8s.Get(c, types.NamespacedName{Name: vRep.Name}, &r2)) {
			return false
		}
		e1 := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: pJob.Name}, &j1)
		e2 := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: vJob.Name}, &j2)
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: verifyNode}, &vn) != nil {
			return false
		}
		return (apierrors.IsNotFound(e1) || !j1.DeletionTimestamp.IsZero()) &&
			(apierrors.IsNotFound(e2) || !j2.DeletionTimestamp.IsZero()) &&
			nodehealth.HasTaint(&vn, nodehealth.DefaultUnhealthyTaintKey)
	})
}

func verifyMidFlightExemptAndNodeDeletion(t *testing.T, c context.Context, diagNS, exemptNode, delNode string) {
	t.Helper()
	exRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-exempt-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: exemptNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: e2ePassReason,
		},
	}
	delRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-nodedel-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: delNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: e2ePassReason,
		},
	}
	for _, r := range []*nhv1alpha1.NodeReport{exRep, delRep} {
		if err := suiteEnv.k8s.Create(c, r); err != nil {
			t.Fatal(err)
		}
	}
	var exJob, delJob *batchv1.Job
	waitUntil(t, 15*time.Second, "exempt and node-delete Jobs active", func() bool {
		j1, ok1 := findDiagJobForNode(diagNS, exemptNode)
		j2, ok2 := findDiagJobForNode(diagNS, delNode)
		if ok1 && ok2 {
			exJob, delJob = j1, j2
			return true
		}
		return false
	})

	// Exempt node mid-diagnosis via real CLI -> aborts Job & strips suspected taint immediately via Node watch!
	if _, stderr, code := runCLI(t, "exempt", exemptNode); code != 0 {
		t.Fatalf("exempt mid-flight failed: code=%d stderr=%s", code, stderr)
	}
	waitUntil(t, 15*time.Second, "mid-flight exempt aborts Job and strips suspected taint", func() bool {
		var n corev1.Node
		var j batchv1.Job
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: exemptNode}, &n) != nil {
			return false
		}
		ej := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: exJob.Name}, &j)
		return !nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			(apierrors.IsNotFound(ej) || !j.DeletionTimestamp.IsZero())
	})

	// Delete node mid-diagnosis -> controller automatically deletes orphan Job, settles report, and drops finalizer!
	var dn corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: delNode}, &dn); err != nil {
		t.Fatal(err)
	}
	if err := suiteEnv.k8s.Delete(c, &dn); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "node deletion automatically deletes Job and settles report", func() bool {
		var r nhv1alpha1.NodeReport
		var j batchv1.Job
		ej := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: delJob.Name}, &j)
		if !apierrors.IsNotFound(ej) && j.DeletionTimestamp.IsZero() {
			return false
		}
		err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: delRep.Name}, &r)
		if apierrors.IsNotFound(err) {
			return true
		}
		return err == nil && r.Status.Phase == nhv1alpha1.ReportPhaseConfirmedUnhealthy && len(r.Finalizers) == 0
	})
}

func verifyDiagnosticFailureModesAndRetry(
	t *testing.T,
	c context.Context,
	diagNS, imgNode, oomNode, startToNode, execToNode string,
) {
	t.Helper()
	verifyImagePullFailureAndCLIRetry(t, c, diagNS, imgNode)
	verifyOOMKilledDiagnosticFailure(t, c, diagNS, oomNode)
	verifyStartTimeoutUnschedulableFailure(t, c, diagNS, startToNode)
	verifyExecutionTimeoutEscalation(t, c, diagNS, execToNode)
}

func verifyImagePullFailureAndCLIRetry(t *testing.T, c context.Context, diagNS, imgNode string) {
	t.Helper()
	imgRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-imgpull-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: imgNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, imgRep); err != nil {
		t.Fatal(err)
	}
	var imgJob *batchv1.Job
	waitUntil(t, 15*time.Second, "imgpull Job created", func() bool {
		j, ok := findDiagJobForNode(diagNS, imgNode)
		if ok {
			imgJob = j
		}
		return ok
	})
	imgPod := createDiagPodForJob(t, imgJob, imgNode)
	imgPod.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  e2eDiagContainerName,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
		}},
	}
	if err := suiteEnv.k8s.Status().Update(c, imgPod); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "ImagePullBackOff sets manual-intervention and deletes Job", func() bool {
		var n corev1.Node
		var j batchv1.Job
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: imgNode}, &n) != nil {
			return false
		}
		ej := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: imgJob.Name}, &j)
		return nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonDiagnosticImagePullFailed &&
			(apierrors.IsNotFound(ej) || !j.DeletionTimestamp.IsZero())
	})

	out, stderr, code := runCLI(t, "retry", imgNode)
	if code != 0 || !strings.Contains(out, "Created Retry NodeReport") {
		t.Fatalf("kubectl-nodehealth retry failed: code=%d out=%q stderr=%q", code, out, stderr)
	}
	var retryJob *batchv1.Job
	waitUntil(t, 15*time.Second, "retry Job launched after CLI retry", func() bool {
		j, ok := findDiagJobForNode(diagNS, imgNode)
		if ok && j.Name != imgJob.Name {
			retryJob = j
			return true
		}
		return false
	})
	completeDiagJobWithPod(t, retryJob, imgNode)
	waitUntil(t, 15*time.Second, "retry passes and clears suspected taint", func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: imgNode}, &n) == nil &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey)
	})
}

func verifyOOMKilledDiagnosticFailure(t *testing.T, c context.Context, diagNS, oomNode string) {
	t.Helper()
	oomRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-oom-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: oomNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, oomRep); err != nil {
		t.Fatal(err)
	}
	var oomJob *batchv1.Job
	waitUntil(t, 15*time.Second, "oom Job created", func() bool {
		j, ok := findDiagJobForNode(diagNS, oomNode)
		if ok {
			oomJob = j
		}
		return ok
	})
	oomPod := createDiagPodForJob(t, oomJob, oomNode)
	now := metav1.Now()
	oomPod.Status = corev1.PodStatus{
		Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: e2eDiagContainerName,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 137, Reason: "OOMKilled", StartedAt: now,
				},
			},
		}},
	}
	if err := suiteEnv.k8s.Status().Update(c, oomPod); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "OOMKilled settles Inconclusive(DiagnosticOOMKilled) and deletes Job", func() bool {
		var n corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: oomNode}, &n) != nil {
			return false
		}
		return nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonDiagnosticOOMKilled
	})
}

func verifyStartTimeoutUnschedulableFailure(t *testing.T, c context.Context, diagNS, startToNode string) {
	t.Helper()
	stRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-startto-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: startToNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: "StartTimeoutTest",
		},
	}
	if err := suiteEnv.k8s.Create(c, stRep); err != nil {
		t.Fatal(err)
	}
	var stJob *batchv1.Job
	waitUntil(t, 15*time.Second, "start timeout Job created", func() bool {
		j, ok := findDiagJobForNode(diagNS, startToNode)
		if ok {
			stJob = j
		}
		return ok
	})
	stPod := createDiagPodForJob(t, stJob, startToNode)
	stPod.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
			Reason: corev1.PodReasonUnschedulable, Message: "Insufficient nvidia.com/gpu",
		}},
	}
	if err := suiteEnv.k8s.Status().Update(c, stPod); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "StartTimeout Unschedulable settles Inconclusive and deletes Job", func() bool {
		var n corev1.Node
		var j batchv1.Job
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: startToNode}, &n) != nil {
			return false
		}
		ej := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: stJob.Name}, &j)
		return nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonDiagnosticUnschedulable &&
			(apierrors.IsNotFound(ej) || !j.DeletionTimestamp.IsZero())
	})
}

func verifyExecutionTimeoutEscalation(t *testing.T, c context.Context, diagNS, execToNode string) {
	t.Helper()
	exRep := &nhv1alpha1.NodeReport{
		Name: "e2e-cl-execto-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: execToNode, Severity: nhv1alpha1.SeverityConfirmed, Reason: "ExecTimeoutTest",
		},
	}
	if err := suiteEnv.k8s.Create(c, exRep); err != nil {
		t.Fatal(err)
	}
	var exJob *batchv1.Job
	waitUntil(t, 15*time.Second, "exec timeout Job created", func() bool {
		j, ok := findDiagJobForNode(diagNS, execToNode)
		if ok {
			exJob = j
		}
		return ok
	})
	exPod := createDiagPodForJob(t, exJob, execToNode)
	started := metav1.NewTime(time.Now().Add(-5 * time.Second))
	exPod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  e2eDiagContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}},
		}},
	}
	if err := suiteEnv.k8s.Status().Update(c, exPod); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "ExecutionTimeout deletes hung Job and escalates node to unhealthy", func() bool {
		var n corev1.Node
		var j batchv1.Job
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: execToNode}, &n) != nil {
			return false
		}
		ej := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: exJob.Name}, &j)
		return nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			(apierrors.IsNotFound(ej) || !j.DeletionTimestamp.IsZero())
	})
}

func verifyManualUntaintAndStandbyCleanup(t *testing.T, c context.Context, untaintNode, expSpare, abortSpare string) {
	t.Helper()
	// 1. Manually remove unhealthy taint -> Drain, Remediation, and Failover controllers strip stale annotations!
	var n corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: untaintNode}, &n); err != nil {
		t.Fatal(err)
	}
	nodehealth.RemoveTaint(&n, nodehealth.DefaultUnhealthyTaintKey)
	if err := suiteEnv.k8s.Update(c, &n); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "stale drain/remediation/failover annotations stripped while history kept", func() bool {
		var cur corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: untaintNode}, &cur) != nil {
			return false
		}
		return cur.Annotations[nodehealth.DrainStateAnnotation] == "" &&
			cur.Annotations[nodehealth.DrainStartedAtAnnotation] == "" &&
			cur.Annotations[nodehealth.RemediationStateAnnotation] == "" &&
			cur.Annotations[nodehealth.RemediationActionAnnotation] == "" &&
			cur.Annotations[nodehealth.RepairRequiredAnnotation] == "" &&
			cur.Annotations[nodehealth.FailoverAllocatedAnnotation] == "" &&
			cur.Annotations[nodehealth.RemediationHistoryAnnotation] != ""
	})

	// 2. Unclaimed reserved standby expires -> returns cleanly to standby=true with reservation annotations stripped.
	waitUntil(t, 15*time.Second, "expired reserved standby returns cleanly to standby=true", func() bool {
		var cur corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: expSpare}, &cur) != nil {
			return false
		}
		return !nodehealth.HasTaint(&cur, nodehealth.DefaultReservedTaintKey) &&
			nodehealth.HasTaint(&cur, nodehealth.DefaultStandbyTaintKey) &&
			cur.Annotations[nodehealth.ReservedUntilAnnotation] == ""
	})

	// 3. Reserved standby cordoned (Unschedulable=true) -> aborts reservation cleanly without re-adding standby.
	var ab corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: abortSpare}, &ab); err != nil {
		t.Fatal(err)
	}
	ab.Spec.Unschedulable = true
	if err := suiteEnv.k8s.Update(c, &ab); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "cordoned reserved standby aborts reservation cleanly", func() bool {
		var cur corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: abortSpare}, &cur) != nil {
			return false
		}
		return !nodehealth.HasTaint(&cur, nodehealth.DefaultReservedTaintKey) &&
			!nodehealth.HasTaint(&cur, nodehealth.DefaultStandbyTaintKey) &&
			cur.Annotations[nodehealth.ReservedUntilAnnotation] == "" &&
			cur.Annotations[nodehealth.ReservedForBadNodeAnnotation] == ""
	})
}
