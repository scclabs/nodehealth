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
	"encoding/json"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

func TestE2E_FullStackL1L2L3PolicyCLIAndMetrics(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite   = "core-lifecycle"
		diagNS  = "e2e-core-diag"
		workNS  = "e2e-core-ml"
		polHigh = "e2e-core-policy-high"
		polLow  = "e2e-core-policy-low"
	)
	ensureNamespace(t, diagNS)
	ensureNamespace(t, workNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
		deleteEventsInNamespace(workNS)
	})

	wh := newWebhookSink(t, "core-hmac-secret-v1", "Bearer core-token-v1")
	c := testCtx(t)

	// Pre-create 6 pool nodes so policy status immediately reflects poolNodes=6.
	nodes := []string{
		"e2e-core-n1", "e2e-core-n2", "e2e-core-n3",
		"e2e-core-n4", "e2e-core-n5", "e2e-core-n6",
	}
	for _, name := range nodes {
		createReadyNode(t, name, nodeOpts{suite: suite, gpuCount: "8"})
		nodeCopy := name
		t.Cleanup(func() { forceDeleteReportsForNode(nodeCopy) })
	}

	// Create two overlapping policies to verify priority precedence (high > low).
	createPolicyWithCleanup(t, buildCorePolicyLow(polLow, suite))
	createPolicyWithCleanup(t, buildCorePolicyHigh(polHigh, suite))

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                    "mgr-core",
		suite:                   suite,
		diagNS:                  diagNS,
		webhookSink:             wh,
		reportTTL:               2 * time.Second,
		enableEventBridge:       true,
		eventBridgeAllowedNS:    workNS,
		enableAutoVerify:        true,
		allowedImagePrefixes:    "ghcr.io/scclabs",
		allowedHostPathPrefixes: e2eHostPathDir,
		trustedReportSources:    nodehealth.L1ConditionReportSource,
	})

	// 1. Policy status & priority precedence + CLI status/version verification.
	verifyCorePoliciesAndCLI(t, c, polHigh, polLow)

	// 2. L1 hard condition with holdDuration + AutoClearHealthy + HMAC webhook.
	verifyCoreL1HoldAndAutoClear(t, c, wh, "e2e-core-n1")

	// 3. L1 soft condition (QuarantineSuspected) -> trusted report -> profile routing + storageTestPath -> pass + GC.
	verifyCoreL1SoftConditionAndProfile(t, c, wh, diagNS, "e2e-core-n2")

	// 4. L1 ExpectedAllocatable capacity drift -> quarantine -> Verify blocked until GPU count restored -> Verify pass.
	verifyCoreCapacityDriftAndVerify(t, c, diagNS, "e2e-core-n3")

	// 5. L2 EventBridge 2-task aggregation -> diagnostic fail -> L3 escalation -> sibling settle -> CLI verify recover.
	verifyCoreEventBridgeEscalationAndVerify(t, c, wh, diagNS, workNS, "e2e-core-n4")

	// 6. Idle Patrol (pass + busy yield + failure escalation) & Onboarding AutoVerify & CLI exempt/report.
	verifyCorePatrolAutoVerifyAndCLI(t, c, diagNS, "e2e-core-n5", "e2e-core-n6")

	// 7. Scrape live /metrics from bin/nodehealth and verify core observability contracts.
	verifyCoreMetricsContract(t, mgr.proc)

	// 8. Graceful shutdown leaves zero active orphan jobs and zero webhook auth failures.
	mgr.proc.gracefulStop()
	assertNoActiveJobsInNamespace(t, diagNS)
	wh.mu.Lock()
	authFails := wh.authFailures
	wh.mu.Unlock()
	if authFails != 0 {
		t.Fatalf("expected 0 webhook HMAC/Bearer auth failures, got %d", authFails)
	}
}

const e2eCondGPUThrottled = "GPUThrottled"

func buildCorePolicyLow(name, suite string) *nhv1alpha1.NodeHealthPolicy {
	return &nhv1alpha1.NodeHealthPolicy{
		Name: name,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            10,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			UnhealthyConditions: []string{e2eCondGPUXid},
			Budget:              &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(10)), MinAllowed: new(int32(1))},
		},
	}
}

func buildCorePolicyHigh(name, suite string) *nhv1alpha1.NodeHealthPolicy {
	return &nhv1alpha1.NodeHealthPolicy{
		Name: name,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:         100,
			NodeSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			AutoClearHealthy: new(true),
			ConditionRules: []nhv1alpha1.ConditionPolicyRule{
				{
					Type:            "GPUXidError",
					UnhealthyStatus: e2eCondTrue,
					Action:          nhv1alpha1.ConditionActionUnhealthy,
					HoldDuration:    &metav1.Duration{Duration: 2 * time.Second},
				},
				{
					Type:            e2eCondGPUThrottled,
					UnhealthyStatus: e2eCondTrue,
					Action:          nhv1alpha1.ConditionActionSuspected,
					HoldDuration:    &metav1.Duration{Duration: 0},
					ReportReason:    e2eCondGPUThrottled,
				},
			},
			ExpectedAllocatable: &nhv1alpha1.ExpectedAllocatableSpec{
				Resources:    map[string]string{e2eGPUResourceName: "8"},
				Action:       nhv1alpha1.ConditionActionUnhealthy,
				HoldDuration: &metav1.Duration{Duration: 0},
			},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(50)),
				MinAllowed:          new(int32(3)),
				MaxSuspectedPercent: new(int32(34)),
				MaxSuspectedMin:     new(int32(2)),
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
				Window:           &metav1.Duration{Duration: 30 * time.Minute},
				TrustedSources:   []string{nodehealth.L1ConditionReportSource},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "default-suite",
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:         "default-suite",
						Image:        e2eDefaultDiagImage,
						TmpSizeLimit: "256Mi",
						MetricRules: []nhv1alpha1.MetricRule{
							{Name: e2eMetricBusBW, Operator: e2eOpGTE, Threshold: "200"},
							{Name: "rdma-latency-us", Operator: "lte", Threshold: "5.0"},
							{Name: "ecc-uncorrected", Operator: "eq", Threshold: "0"},
						},
					},
					{
						Name:            "throttle-storage",
						MatchReasons:    []string{e2eCondGPUThrottled},
						Image:           e2eDefaultDiagImage,
						Command:         []string{"/opt/diag/bin/diag-runner.sh"},
						Args:            []string{"--suite", "slow-node-verify"},
						TmpSizeLimit:    "256Mi",
						ShmSize:         "1Gi",
						StorageTestPath: e2eHostPathDir + "/bench",
						Env:             map[string]string{"NCCL_DEBUG": "WARN"},
						MetricRules: []nhv1alpha1.MetricRule{
							{Name: e2eMetricBusBW, Operator: e2eOpGTE, Threshold: "200"},
							{Name: "ecc-uncorrected", Operator: "eq", Threshold: "0"},
						},
					},
					{
						Name:                  "patrol-busy",
						MatchReasons:          []string{"PatrolBusyTest"},
						Image:                 e2eDefaultDiagImage,
						PendingTimeoutSeconds: 1,
					},
				},
			},
		},
	}
}

func verifyCorePoliciesAndCLI(t *testing.T, c context.Context, polHigh, polLow string) {
	t.Helper()
	waitUntil(t, 15*time.Second, "high priority policy owns all 6 pool nodes", func() bool {
		var high, low nhv1alpha1.NodeHealthPolicy
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: polHigh}, &high); err != nil {
			return false
		}
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: polLow}, &low); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(high.Status.Conditions, "Ready")
		return cond != nil && cond.Status == metav1.ConditionTrue &&
			high.Status.PoolNodes == 6 && high.Status.BudgetLimit == 3 &&
			high.Status.SuspectedBudgetLimit == 3 && low.Status.PoolNodes == 0
	})

	verOut, _, code := runCLI(t, "version")
	if code != 0 || strings.TrimSpace(verOut) == "" {
		t.Fatalf("kubectl-nodehealth version failed: code=%d out=%q", code, verOut)
	}

	jsonOut, stderr, code := runCLI(t, "status", "--policy", polHigh, "-o", "json")
	if code != 0 {
		t.Fatalf("kubectl-nodehealth status json failed: code=%d stderr=%s", code, stderr)
	}
	var parsed struct {
		Policies []struct {
			Name        string `json:"name"`
			PoolNodes   int32  `json:"poolNodes"`
			BudgetLimit int32  `json:"budgetLimit"`
			Ready       string `json:"ready"`
		} `json:"policies"`
	}
	if err := json.Unmarshal([]byte(jsonOut), &parsed); err != nil {
		t.Fatalf("unmarshal status json: %v\n%s", err, jsonOut)
	}
	if len(parsed.Policies) != 1 || parsed.Policies[0].PoolNodes != 6 || parsed.Policies[0].Ready != e2eCondTrue {
		t.Fatalf("unexpected CLI status output: %+v", parsed)
	}

	tblOut, stderr, code := runCLI(t, "status", "--policy", polHigh)
	if code != 0 || !strings.Contains(tblOut, polHigh) {
		t.Fatalf("kubectl-nodehealth status table failed: code=%d stderr=%s out=%s", code, stderr, tblOut)
	}
}

func verifyCoreL1HoldAndAutoClear(t *testing.T, c context.Context, wh *webhookSink, nodeName string) {
	t.Helper()
	// Set GPUXidError=True with current transition time (holdDuration=2s; >1s avoids RFC3339 second truncation).
	setNodeCondition(t, nodeName, "GPUXidError", corev1.ConditionTrue, time.Now(), "Xid 79")
	time.Sleep(350 * time.Millisecond)
	var mid corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &mid); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&mid, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatalf("node %s was tainted before 2s conditionHoldDuration elapsed", nodeName)
	}

	waitUntil(t, 15*time.Second, "node quarantined after holdDuration and webhook delivered", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			cur.Annotations[nodehealth.QuarantineSourceAnnotation] == "L1/condition" &&
			wh.HasEvent(notify.EventNodeQuarantined, nodeName)
	})

	// Recover condition -> autoClearHealthy=true clears taint and emits NodeRecovered.
	setNodeCondition(t, nodeName, "GPUXidError", corev1.ConditionFalse, time.Now(), "recovered")
	waitUntil(t, 15*time.Second, "node auto-cleared and NodeRecovered webhook delivered", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			cur.Annotations[nodehealth.QuarantineReasonAnnotation] == "" &&
			wh.HasEvent(notify.EventNodeRecovered, nodeName)
	})
}

func verifyCoreL1SoftConditionAndProfile(
	t *testing.T,
	c context.Context,
	wh *webhookSink,
	diagNS, nodeName string,
) {
	t.Helper()
	suiteEnv.proxy.SetDefaultLog(e2eDiagPassLogs)
	setNodeCondition(t, nodeName, e2eCondGPUThrottled, corev1.ConditionTrue,
		time.Now().Add(-time.Minute), "thermal throttle")

	var diagJob *batchv1.Job
	waitUntil(t, 15*time.Second, "soft L1 condition applies suspected taint and matched profile Job", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) ||
			nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) {
			return false
		}
		j, ok := findDiagJobForNode(diagNS, nodeName)
		if !ok {
			return false
		}
		diagJob = j
		return true
	})

	// Assert profile routing rendered direct exec Args, StorageTestPath HostPath, ShmSize, Env, and /tmp.
	spec := diagJob.Spec.Template.Spec
	if len(spec.Containers) != 1 || len(spec.Containers[0].Args) != 2 || spec.Containers[0].Args[1] != "slow-node-verify" {
		t.Fatalf("expected direct-exec args for throttle-storage profile, got cmd=%v args=%v",
			spec.Containers[0].Command, spec.Containers[0].Args)
	}
	hasStorageVol, hasShmVol, hasStorageEnv := false, false, false
	for _, v := range spec.Volumes {
		if v.Name == "storage-test" && v.HostPath != nil && v.HostPath.Path == e2eHostPathDir+"/bench" {
			hasStorageVol = true
		}
		if v.Name == "dshm" && v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory {
			hasShmVol = true
		}
	}
	for _, e := range spec.Containers[0].Env {
		if e.Name == "DIAG_STORAGE_PATH" && e.Value == e2eHostPathDir+"/bench" {
			hasStorageEnv = true
		}
	}
	if !hasStorageVol || !hasShmVol || !hasStorageEnv {
		t.Fatalf("missing expected profile mounts/env: storageVol=%v shmVol=%v storageEnv=%v",
			hasStorageVol, hasShmVol, hasStorageEnv)
	}

	// Clear soft condition before completing Job so L1 won't re-file after recovery.
	setNodeCondition(t, nodeName, e2eCondGPUThrottled, corev1.ConditionFalse, time.Now(), "normal")
	completeDiagJobWithPod(t, diagJob, nodeName)

	// Suspected taint cleared, diag-history written, NodeRecovered webhook sent, AND report TTL GC'd (2s)!
	waitUntil(t, 15*time.Second, "soft condition cleared, history recorded, and report GC'd", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		if nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		if _, ok := nodehealth.LastClearedAt(&cur); !ok || cur.Annotations[nodehealth.DiagHistoryAnnotation] == "" {
			return false
		}
		if !wh.HasEvent(notify.EventNodeRecovered, nodeName) {
			return false
		}
		var reps nhv1alpha1.NodeReportList
		if err := suiteEnv.k8s.List(c, &reps); err != nil {
			return false
		}
		for i := range reps.Items {
			if reps.Items[i].Spec.NodeName == nodeName {
				return false
			}
		}
		return true
	})
}

func verifyCoreCapacityDriftAndVerify(t *testing.T, c context.Context, diagNS, nodeName string) {
	t.Helper()
	var n corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatal(err)
	}
	n.Status.Allocatable[corev1.ResourceName(e2eGPUResourceName)] = resource.MustParse("7")
	if err := suiteEnv.k8s.Status().Update(c, &n); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 15*time.Second, "capacity drift quarantines node with CapacityDeficit", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			strings.Contains(cur.Annotations[nodehealth.QuarantineReasonAnnotation], "CapacityDeficit")
	})

	// Attempting Verify while still at 7 GPUs must be rejected without removing unhealthy taint.
	blockedVerify := &nhv1alpha1.NodeReport{
		Name: "e2e-core-verify-blocked-cap",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: nodeName,
			Action:   nhv1alpha1.ActionVerify,
			Reason:   e2eReasonPostRepair,
		},
	}
	if err := suiteEnv.k8s.Create(c, blockedVerify); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "Verify rejected while CapacityDeficit active", func() bool {
		var rep nhv1alpha1.NodeReport
		err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: blockedVerify.Name}, &rep)
		if apierrors.IsNotFound(err) {
			return true // Already settled and TTL-GC'd; check node below.
		}
		return err == nil && rep.Status.Phase == nhv1alpha1.ReportPhaseConfirmedUnhealthy
	})
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatal(err)
	}
	if !nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatalf("node %s should remain unhealthy while GPU count is 7", nodeName)
	}

	// Restore GPU allocatable to 8, wait for AutoClear or verify via CLI.
	// Since policy has autoClearHealthy=true and source=L1/condition, verify taint clears cleanly.
	n.Status.Allocatable[corev1.ResourceName(e2eGPUResourceName)] = resource.MustParse("8")
	if err := suiteEnv.k8s.Status().Update(c, &n); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "capacity restored clears unhealthy taint", func() bool {
		var cur corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur) == nil &&
			!nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})
	assertNoActiveJobsInNamespace(t, diagNS)
}

func verifyCoreEventBridgeEscalationAndVerify(
	t *testing.T,
	c context.Context,
	wh *webhookSink,
	diagNS, workNS, nodeName string,
) {
	t.Helper()
	// Configure pod log proxy to return failing metrics for node-4 first.
	suiteEnv.proxy.SetDefaultLog(e2eDiagFailLogs)

	now := time.Now().UTC()
	for i, taskName := range []string{"train-a", "train-b"} {
		ev := &eventsv1.Event{
			Namespace: workNS, Name: "e2e-core-ev-" + taskName,
			EventTime:           metav1.NewMicroTime(now.Add(time.Duration(i) * time.Millisecond)),
			Type:                corev1.EventTypeWarning,
			Reason:              nodehealth.SuspectedNodeFaultEventReason,
			Action:              nodehealth.SuspectedNodeFaultEventReason,
			ReportingController: "training",
			ReportingInstance:   "training-0",
			Regarding: corev1.ObjectReference{
				APIVersion: "training.scclabs.dev/v1alpha1",
				Kind:       e2eKindTrainTask,
				Namespace:  workNS,
				Name:       taskName,
			},
			Related: &corev1.ObjectReference{APIVersion: "v1", Kind: e2eKindNode, Name: nodeName},
			Note:    "node=" + nodeName + " source=training reason=NCCLTimeout: allreduce stall",
		}
		if err := suiteEnv.k8s.Create(c, ev); err != nil {
			t.Fatal(err)
		}
	}

	var failJob *batchv1.Job
	waitUntil(t, 15*time.Second, "EventBridge triggers suspected taint and single Job", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		j, ok := findDiagJobForNode(diagNS, nodeName)
		if !ok {
			return false
		}
		failJob = j
		return true
	})

	completeDiagJobWithPod(t, failJob, nodeName)

	// Failing MetricRules -> escalate to node-unhealthy, strip node-suspected, emit DiagnosticFailed webhook.
	waitUntil(t, 15*time.Second, "failing metrics escalate node to permanent unhealthy", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			!nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) &&
			wh.HasEvent(notify.EventDiagnosticFailed, nodeName)
	})

	// Switch pod logs to passing metrics and run real `kubectl-nodehealth verify`.
	suiteEnv.proxy.SetDefaultLog(e2eDiagPassLogs)
	stdout, stderr, code := runCLI(t, "verify", nodeName, "--reason", e2eReasonPostRepair)
	if code != 0 || !strings.Contains(stdout, "Created Verify NodeReport") {
		t.Fatalf("kubectl-nodehealth verify failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	var verifyJob *batchv1.Job
	waitUntil(t, 15*time.Second, "verify Job created via CLI", func() bool {
		var jobs batchv1.JobList
		if err := suiteEnv.k8s.List(c, &jobs, client.InNamespace(diagNS)); err != nil {
			return false
		}
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if j.Annotations[nodehealth.NodeNameAnnotation] == nodeName &&
				j.Annotations[nodehealth.ReportActionAnnotation] == string(nhv1alpha1.ActionVerify) {
				verifyJob = j
				return true
			}
		}
		return false
	})
	completeDiagJobWithPod(t, verifyJob, nodeName)

	waitUntil(t, 15*time.Second, "CLI verify clears unhealthy taint and emits NodeRecovered", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			wh.HasEvent(notify.EventNodeRecovered, nodeName)
	})
}

func verifyCorePatrolAutoVerifyAndCLI(t *testing.T, c context.Context, diagNS, patrolNode, onboardNode string) {
	t.Helper()
	// 1) Idle Patrol via CLI -> passes without tainting node, writes last-patrolled-at, leaves diag-history empty.
	suiteEnv.proxy.SetDefaultLog(e2eDiagPassLogs)
	out, stderr, code := runCLI(t, "patrol", patrolNode)
	if code != 0 || !strings.Contains(out, "Created Patrol NodeReport") {
		t.Fatalf("kubectl-nodehealth patrol failed: code=%d out=%q stderr=%q", code, out, stderr)
	}

	var patrolJob *batchv1.Job
	waitUntil(t, 15*time.Second, "patrol Job created without suspected taint", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: patrolNode}, &cur); err != nil {
			return false
		}
		if nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			t.Errorf("patrol must not taint node with suspected")
			return false
		}
		j, ok := findDiagJobForNode(diagNS, patrolNode)
		if !ok {
			return false
		}
		patrolJob = j
		return true
	})
	completeDiagJobWithPod(t, patrolJob, patrolNode)

	waitUntil(t, 15*time.Second, "patrol cleared with last-patrolled-at and no diag-history", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: patrolNode}, &cur); err != nil {
			return false
		}
		_, hasPatrol := nodehealth.LastPatrolledAt(&cur)
		return hasPatrol && cur.Annotations[nodehealth.DiagHistoryAnnotation] == ""
	})

	// 2) Patrol busy yield (pendingTimeoutSeconds=1): Pending Job yields and is deleted cleanly.
	busyPatrol := &nhv1alpha1.NodeReport{
		Name: "e2e-core-patrol-busy",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: patrolNode,
			Action:   nhv1alpha1.ActionPatrol,
			Reason:   "PatrolBusyTest",
		},
	}
	if err := suiteEnv.k8s.Create(c, busyPatrol); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "busy patrol yields as Cleared(NodeBusy) and deletes Job", func() bool {
		var rep nhv1alpha1.NodeReport
		err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: busyPatrol.Name}, &rep)
		settled := apierrors.IsNotFound(err) || (err == nil && rep.Status.Phase == nhv1alpha1.ReportPhaseCleared)
		if !settled {
			return false
		}
		var jobs batchv1.JobList
		if listErr := suiteEnv.k8s.List(c, &jobs, client.InNamespace(diagNS)); listErr != nil {
			return false
		}
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if j.Annotations[nodehealth.NodeNameAnnotation] == patrolNode &&
				j.Annotations[nodehealth.DiagnosticProfileAnnotation] == "patrol-busy" &&
				j.DeletionTimestamp.IsZero() {
				return false
			}
		}
		return true
	})

	verifyCoreAutoVerifyAndCLI(t, c, diagNS, onboardNode)
}

func verifyCoreAutoVerifyAndCLI(t *testing.T, c context.Context, diagNS, onboardNode string) {
	t.Helper()
	// 3) Onboarding AutoVerify on onboardNode.
	var ob corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: onboardNode}, &ob); err != nil {
		t.Fatal(err)
	}
	orig := ob.DeepCopy()
	nodehealth.EnsureTaint(&ob, nodehealth.DefaultUnhealthyTaintKey, nodehealth.TaintValueTrue)
	if ob.Annotations == nil {
		ob.Annotations = map[string]string{}
	}
	ob.Annotations[nodehealth.AutoVerifyAnnotation] = e2eBoolTrue
	if err := suiteEnv.k8s.Patch(c, &ob, client.MergeFrom(orig)); err != nil {
		t.Fatal(err)
	}

	var obJob *batchv1.Job
	waitUntil(t, 15*time.Second, "auto-verify creates Verify report and Job", func() bool {
		var rep nhv1alpha1.NodeReport
		repKey := types.NamespacedName{Name: nodehealth.AutoVerifyReportName(onboardNode)}
		if err := suiteEnv.k8s.Get(c, repKey, &rep); err != nil {
			return false
		}
		if rep.Spec.Action != nhv1alpha1.ActionVerify || !controllerutil.ContainsFinalizer(&rep, nodehealth.ReportFinalizer) {
			return false
		}
		j, ok := findDiagJobForNode(diagNS, onboardNode)
		if !ok {
			return false
		}
		obJob = j
		return true
	})
	completeDiagJobWithPod(t, obJob, onboardNode)
	waitUntil(t, 15*time.Second, "onboarding Verify passes and clears unhealthy taint", func() bool {
		var cur corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: onboardNode}, &cur) == nil &&
			!nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})

	// 4) CLI exempt add/remove & Confirmed+SkipDiagnostic report.
	if _, stderr, code := runCLI(t, "exempt", onboardNode); code != 0 {
		t.Fatalf("kubectl-nodehealth exempt failed: code=%d stderr=%s", code, stderr)
	}
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: onboardNode}, &ob); err != nil {
		t.Fatal(err)
	}
	if !nodehealth.IsExemptNode(&ob) {
		t.Fatalf("expected %s to have exempt annotation", onboardNode)
	}
	if _, stderr, code := runCLI(t, "exempt", "--remove", onboardNode); code != 0 {
		t.Fatalf("kubectl-nodehealth exempt --remove failed: code=%d stderr=%s", code, stderr)
	}
	if _, stderr, code := runCLI(t, e2eCmdReport, "--reason", "ManualHW", "--severity", "Confirmed",
		"--skip-diagnostic", onboardNode); code != 0 {
		t.Fatalf("kubectl-nodehealth report failed: code=%d stderr=%s", code, stderr)
	}
	waitUntil(t, 15*time.Second, "Confirmed+SkipDiagnostic report immediately applies unhealthy taint", func() bool {
		var cur corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: onboardNode}, &cur) == nil &&
			nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})
}

func verifyCoreMetricsContract(t *testing.T, proc *procHandle) {
	t.Helper()
	fams := proc.scrapeMetrics()
	requiredMetrics := []string{
		"nodehealth_build_info",
		"nodehealth_pool_nodes_total",
		"nodehealth_budget_limit",
		"nodehealth_pool_size",
		"nodehealth_quarantined_nodes",
		"nodehealth_quarantine_actions_total",
		"nodehealth_diagnostics_total",
		"nodehealth_diagnostic_profile_results_total",
		"nodehealth_l1_condition_actions_total",
		"nodehealth_event_bridge_events_total",
		"nodehealth_webhook_events_total",
		"nodehealth_reports",
		"nodehealth_reports_gc_total",
	}
	for _, m := range requiredMetrics {
		if _, ok := fams[m]; !ok {
			t.Errorf("expected metric family %q exported on /metrics", m)
		}
	}
	if v, ok := metricValue(fams, "nodehealth_pool_nodes_total", nil); !ok || v != 6 {
		t.Errorf("expected nodehealth_pool_nodes_total=6, got %v (ok=%v)", v, ok)
	}
	if v, ok := metricValue(fams, "nodehealth_webhook_events_total",
		map[string]string{"event": notify.EventNodeQuarantined, e2eKeyResult: notify.ResultSucceeded}); !ok || v < 1 {
		t.Errorf("expected succeeded NodeQuarantined webhook counter >= 1, got %v (ok=%v)", v, ok)
	}
}
