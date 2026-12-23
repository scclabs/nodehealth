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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

func TestE2E_InvalidInputsCLIFlagsCRDAndSecurityCeilings(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	t.Run("manager_cli_flags", runInvalidManagerCLIFlags)
	t.Run("straggler_cli_flags", runInvalidStragglerCLIFlags)
	t.Run("kubectl_plugin_invalid_inputs", runInvalidKubectlPluginInputs)
	t.Run("crd_validation_and_immutability", runCRDValidationAndImmutability)
	t.Run("security_ceilings_and_control_plane", runSecurityCeilingsAndControlPlane)
}

func runInvalidManagerCLIFlags(t *testing.T) {
	badArgs := [][]string{
		{"--max-unhealthy-percent=101"},
		{"--max-unhealthy-percent=10", "--max-suspected-percent=20"},
		{"--unhealthy-taint-key=scclabs.dev/same", "--suspected-taint-key=scclabs.dev/same"},
		{"--shard-id=2", "--shard-count=2"},
		{"--diagnostic-cpu-limit=32", "--diagnostic-max-cpu-limit=16"},
		{"--webhook-url=http://hooks.example.com/nh"},
		{"--webhook-url=http://169.254.169.254/latest/meta-data", "--webhook-allow-http=true"},
		{"--allowed-diagnostic-hostpath-prefixes=/mnt/../etc"},
	}
	for _, args := range badArgs {
		runBinaryExpectFail(t, suiteEnv.managerBin, args...)
	}
}

func runInvalidStragglerCLIFlags(t *testing.T) {
	badArgs := [][]string{
		{"--prometheus-url="},
		{"--prometheus-url=ftp://prom.local"},
		{"--prometheus-url=http://127.0.0.1:9090", "--prom-node-label=bad;label"},
		{"--prometheus-url=http://127.0.0.1:9090", "--prom-rdma-node-label=123invalid"},
	}
	for _, args := range badArgs {
		runBinaryExpectFail(t, suiteEnv.stragglerBin, args...)
	}
}

func runInvalidKubectlPluginInputs(t *testing.T) {
	const (
		nodeName   = "e2e-inv-cli-node"
		flagReason = "--reason"
	)
	createReadyNode(t, nodeName, nodeOpts{suite: "inv-cli"})

	invalidCmds := [][]string{
		{"unknown-subcmd"},
		{e2eKeyStatus, "-o", "yaml"},
		{e2eKeyStatus, "--selector", "invalid===selector"},
		{e2eCmdReport, nodeName}, // missing --reason
		{e2eCmdReport, flagReason, "X", "--severity", "Suspected", "--skip-diagnostic", nodeName},
		{e2eCmdReport, flagReason, "X", "INVALID_UPPER_NODE"},
		{"verify", "INVALID_UPPER_NODE"},
		{"patrol", flagReason, "   ", nodeName},
		{"retry", nodeName}, // healthy node without --force
	}
	for _, cmdArgs := range invalidCmds {
		_, _, code := runCLI(t, cmdArgs...)
		if code == 0 {
			t.Fatalf("expected kubectl-nodehealth %v to fail with non-zero exit code", cmdArgs)
		}
	}

	var n corev1.Node
	if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatal(err)
	}
	nodehealth.EnsureTaint(&n, nodehealth.DefaultUnhealthyTaintKey, nodehealth.TaintValueTrue)
	if err := suiteEnv.k8s.Update(context.Background(), &n); err != nil {
		t.Fatal(err)
	}
	_, stderr, code := runCLI(t, "retry", nodeName)
	if code == 0 || !strings.Contains(stderr, "verify") {
		t.Fatalf("expected retry on unhealthy node to fail directing to verify, code=%d stderr=%q", code, stderr)
	}
}

func runCRDValidationAndImmutability(t *testing.T) {
	const (
		gn1         = "gn-1"
		keyNodeName = "nodeName"
	)
	c := testCtx(t)
	badReports := []map[string]any{
		{keyNodeName: "UPPER_BAD", e2eKeyReason: "Xid"},
		{keyNodeName: gn1, e2eKeyReason: ""},
		{keyNodeName: gn1, e2eKeyReason: "X", "severity": "Suspected", "skipDiagnostic": true},
		{keyNodeName: gn1, e2eKeyReason: "X", e2eKeyAction: "Verify", "skipDiagnostic": true},
		{keyNodeName: gn1, e2eKeyReason: "X", e2eKeyAction: "Verify", "taskRef": "ml/job-1"},
		{keyNodeName: gn1, e2eKeyReason: "X", e2eKeyAction: "Patrol", "severity": "Confirmed"},
		{keyNodeName: gn1, e2eKeyReason: "X", "evidence": strings.Repeat("e", 2049)},
	}
	for i, spec := range badReports {
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": nhv1alpha1.GroupVersion.String(),
			"kind":       "NodeReport",
			"metadata":   map[string]any{e2eKeyName: fmt.Sprintf("e2e-inv-nr-%d", i)},
			"spec":       spec,
		}}
		if err := suiteEnv.k8s.Create(c, u); err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("bad NodeReport %d: got err=%v, want Invalid", i, err)
		}
	}

	good := &nhv1alpha1.NodeReport{
		Name: "e2e-inv-immutable",
		Spec: nhv1alpha1.NodeReportSpec{NodeName: gn1, Reason: e2ePassReason},
	}
	if err := suiteEnv.k8s.Create(c, good); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = suiteEnv.k8s.Delete(context.Background(), good) })
	good.Spec.Severity = nhv1alpha1.SeverityConfirmed
	if err := suiteEnv.k8s.Update(c, good); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("mutating immutable NodeReport.spec: got err=%v, want Invalid", err)
	}

	badPolicies := []map[string]any{
		{"budget": map[string]any{"maxUnhealthyPercent": int64(10), "maxSuspectedPercent": int64(25)}},
		{"diagnostics": map[string]any{
			"defaultProfile": "missing",
			"profiles":       []any{map[string]any{e2eKeyName: "real", "image": "img:v1"}},
		}},
		{"conditionRules": []any{
			map[string]any{"type": "Dup", e2eKeyAction: "QuarantineUnhealthy"},
			map[string]any{"type": "Dup", e2eKeyAction: "QuarantineSuspected"},
		}},
	}
	for i, spec := range badPolicies {
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": nhv1alpha1.GroupVersion.String(),
			"kind":       "NodeHealthPolicy",
			"metadata":   map[string]any{e2eKeyName: fmt.Sprintf("e2e-inv-nhp-%d", i)},
			"spec":       spec,
		}}
		if err := suiteEnv.k8s.Create(c, u); err == nil || !apierrors.IsInvalid(err) {
			t.Fatalf("bad NodeHealthPolicy %d: got err=%v, want Invalid", i, err)
		}
	}
}

func runSecurityCeilingsAndControlPlane(t *testing.T) {
	const (
		suite  = "inv-sec"
		diagNS = "e2e-inv-sec-diag"
	)
	ensureNamespace(t, diagNS)
	c := testCtx(t)

	cpNode := "e2e-inv-cp-1"
	createReadyNode(t, cpNode, nodeOpts{
		suite:       suite,
		extraLabels: map[string]string{"node-role.kubernetes.io/control-plane": ""},
	})
	t.Cleanup(func() { forceDeleteReportsForNode(cpNode) })

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                    "mgr-inv-sec",
		suite:                   suite,
		diagNS:                  diagNS,
		enableDrain:             false,
		enableRemediation:       false,
		diagnosticRunAsNonRoot:  true,
		diagnosticHostNetwork:   false,
		diagnosticAllowIPCLock:  false,
		allowedImagePrefixes:    "ghcr.io/scclabs",
		allowedHostPathPrefixes: e2eHostPathDir,
	})

	violations := buildSecurityViolationPolicies(suite)
	for _, p := range violations {
		if err := suiteEnv.k8s.Create(c, p); err != nil {
			t.Fatalf("create violating policy %s: %v", p.Name, err)
		}
		pName := p.Name
		t.Cleanup(func() {
			var cur nhv1alpha1.NodeHealthPolicy
			if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: pName}, &cur); err == nil {
				_ = suiteEnv.k8s.Delete(context.Background(), &cur)
			}
		})
	}

	waitUntil(t, 15*time.Second, "all violating policies marked Ready=False", func() bool {
		for _, p := range violations {
			var cur nhv1alpha1.NodeHealthPolicy
			if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: p.Name}, &cur); err != nil {
				return false
			}
			cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
			if cond == nil || cond.Status != metav1.ConditionFalse {
				return false
			}
		}
		return true
	})

	fams := mgr.proc.scrapeMetrics()
	if v, ok := metricValue(fams, "nodehealth_policies_invalid", nil); !ok || v < float64(len(violations)) {
		t.Fatalf("expected nodehealth_policies_invalid >= %d, got %v (ok=%v)", len(violations), v, ok)
	}

	for _, p := range violations {
		_ = suiteEnv.k8s.Delete(c, p)
	}
	waitUntil(t, 15*time.Second, "nodehealth_policies_invalid returns to 0", func() bool {
		v, ok := metricValue(mgr.proc.scrapeMetrics(), "nodehealth_policies_invalid", nil)
		return ok && v == 0
	})

	setNodeCondition(t, cpNode, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "xid")
	cpRep := &nhv1alpha1.NodeReport{
		Name: "e2e-inv-cp-report",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName:       cpNode,
			Severity:       nhv1alpha1.SeverityConfirmed,
			SkipDiagnostic: true,
			Reason:         "ManualTest",
		},
	}
	if err := suiteEnv.k8s.Create(c, cpRep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "control-plane report settled Cleared(ControlPlaneProtected)", func() bool {
		var r nhv1alpha1.NodeReport
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: cpRep.Name}, &r) == nil &&
			r.Status.Phase == nhv1alpha1.ReportPhaseCleared
	})
	var gotCP corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: cpNode}, &gotCP); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&gotCP, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("control-plane node must NEVER be tainted when allow-control-plane=false")
	}

	mgr.proc.gracefulStop()
}

func buildSecurityViolationPolicies(suite string) []*nhv1alpha1.NodeHealthPolicy {
	sel := &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}}
	return []*nhv1alpha1.NodeHealthPolicy{
		{
			Name: "e2e-sec-hostnet",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "p",
					Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: "p", Image: e2eDefaultDiagImage, HostNetwork: true}},
				},
			},
		},
		{
			Name: "e2e-sec-imgprefix",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "p",
					Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: "p", Image: "ghcr.io/scclabs-evil/diag:v1"}},
				},
			},
		},
		{
			Name: "e2e-sec-cpubypass",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "p",
					Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: "p", Image: e2eDefaultDiagImage, CPULimit: "0m"}},
				},
			},
		},
		{
			Name: "e2e-sec-hostpath",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "p",
					Profiles: []nhv1alpha1.DiagnosticProfile{{
						Name:            "p",
						Image:           e2eDefaultDiagImage,
						StorageTestPath: e2eHostPathDir + "/../etc",
					}},
				},
			},
		},
		{
			Name: "e2e-sec-nonroot-override",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "p",
					Profiles: []nhv1alpha1.DiagnosticProfile{{
						Name:         "p",
						Image:        e2eDefaultDiagImage,
						RunAsNonRoot: new(false),
					}},
				},
			},
		},
		{
			Name: "e2e-sec-critical-pc",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Diagnostics: &nhv1alpha1.DiagnosticsSpec{
					DefaultProfile: "p",
					Profiles: []nhv1alpha1.DiagnosticProfile{{
						Name:              "p",
						Image:             e2eDefaultDiagImage,
						PriorityClassName: "system-cluster-critical",
					}},
				},
			},
		},
		{
			Name: "e2e-sec-drain-ceiling",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Drain:        &nhv1alpha1.DrainSpec{Enabled: new(true)},
			},
		},
		{
			Name: "e2e-sec-rem-ceiling",
			Spec: nhv1alpha1.NodeHealthPolicySpec{
				NodeSelector: sel,
				Remediation:  &nhv1alpha1.RemediationSpec{Enabled: new(true)},
			},
		},
	}
}

func TestE2E_ConcurrencyConflictsBudgetRaceAndEventFlood(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite     = "conc-stress"
		diagNS    = "e2e-conc-diag"
		allowedNS = "e2e-conc-allowed"
		evilNS    = "e2e-conc-evil"
		polName   = "e2e-conc-policy"
		concNode1 = "e2e-conc-n1"
	)
	for _, ns := range []string{diagNS, allowedNS, evilNS} {
		ensureNamespace(t, ns)
	}
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
		deleteEventsInNamespace(allowedNS)
		deleteEventsInNamespace(evilNS)
	})

	wh := newWebhookSink(t, "", "")
	c := testCtx(t)

	poolNodes := make([]string, 8)
	for i := range 8 {
		name := fmt.Sprintf("e2e-conc-n%d", i+1)
		poolNodes[i] = name
		createReadyNode(t, name, nodeOpts{suite: suite})
		nc := name
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
	}

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            300,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			UnhealthyConditions: []string{e2eCondGPUXid},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(25)),
				MinAllowed:          new(int32(2)),
				MaxSuspectedPercent: new(int32(0)),
				MaxSuspectedMin:     new(int32(1)),
			},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
				Window:           &metav1.Duration{Duration: 30 * time.Minute},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: e2eProfileBasic,
				Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: e2eProfileBasic, Image: e2eDefaultDiagImage}},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                 "mgr-conc",
		suite:                suite,
		diagNS:               diagNS,
		webhookSink:          wh,
		enableEventBridge:    true,
		eventBridgeAllowedNS: allowedNS,
	})

	waitUntil(t, 15*time.Second, "policy active with 8 nodes, total=2, suspected=1", func() bool {
		var p nhv1alpha1.NodeHealthPolicy
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: polName}, &p) == nil &&
			p.Status.PoolNodes == 8 && p.Status.BudgetLimit == 2 && p.Status.SuspectedBudgetLimit == 1
	})

	burstJob := verifyConcurrentReportBurstWith409(t, c, diagNS, concNode1)
	verifyConcurrentBudgetStorm(t, c, wh, poolNodes)
	settleBurstReportsUnderChurn(t, c, diagNS, concNode1, burstJob)
	verifySpoofAndStaleEventRejection(t, c, allowedNS, evilNS, concNode1)

	mgr.proc.gracefulStop()
}

func verifyConcurrentReportBurstWith409(t *testing.T, c context.Context, diagNS, nodeName string) *batchv1.Job {
	t.Helper()
	suiteEnv.proxy.InjectPatchConflicts("/api/v1/nodes/"+nodeName, 3)
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rep := &nhv1alpha1.NodeReport{
				Name: fmt.Sprintf("e2e-conc-burst-%02d", idx),
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: nodeName,
					Severity: nhv1alpha1.SeveritySuspected,
					TaskRef:  fmt.Sprintf("ml/burst-task-%02d", idx),
					Reason:   e2ePassReason,
				},
			}
			_ = suiteEnv.k8s.Create(context.Background(), rep)
		}(i)
	}
	wg.Wait()

	var burstJob *batchv1.Job
	waitUntil(t, 15*time.Second, "strictly 1 diagnostic Job created despite 12 concurrent reports", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var jobs batchv1.JobList
		if err := suiteEnv.k8s.List(c, &jobs, client.InNamespace(diagNS),
			client.MatchingLabels{nodehealth.NodeLabel: nodeName}); err != nil {
			return false
		}
		if len(jobs.Items) == 1 {
			burstJob = &jobs.Items[0]
			return true
		}
		return false
	})
	if suiteEnv.proxy.InjectedConflicts() < 1 {
		t.Fatalf("expected at least 1 injected 409 Conflict retried cleanly on %s", nodeName)
	}
	return burstJob
}

func verifyConcurrentBudgetStorm(t *testing.T, c context.Context, wh *webhookSink, poolNodes []string) {
	t.Helper()
	for _, n := range poolNodes[1:3] {
		for _, task := range []string{"ml/s-a", "ml/s-b"} {
			rep := &nhv1alpha1.NodeReport{
				Name: fmt.Sprintf("e2e-conc-sub-%s-%s", n, strings.ReplaceAll(task, "/", "-")),
				Spec: nhv1alpha1.NodeReportSpec{
					NodeName: n,
					Severity: nhv1alpha1.SeveritySuspected,
					TaskRef:  task,
					Reason:   e2ePassReason,
				},
			}
			if err := suiteEnv.k8s.Create(c, rep); err != nil {
				t.Fatal(err)
			}
		}
	}

	var l1WG sync.WaitGroup
	for _, n := range poolNodes[3:] {
		l1WG.Add(1)
		go func(nodeName string) {
			defer l1WG.Done()
			setNodeCondition(t, nodeName, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "burst xid")
		}(n)
	}
	l1WG.Wait()

	waitUntil(t, 15*time.Second, "exactly 1 L1 node takes reserved slot while suspected stays capped at 1", func() bool {
		unh, sus := countTaintedNodes(t, poolNodes)
		return unh == 1 && sus == 1 && wh.HasEvent(notify.EventQuarantineBlockedByBudget, "")
	})
	time.Sleep(500 * time.Millisecond)
	unh, sus := countTaintedNodes(t, poolNodes)
	if unh != 1 || sus != 1 {
		t.Fatalf("QuarantineBudget invariant violated under concurrent race: unhealthy=%d suspected=%d (want 1, 1)",
			unh, sus)
	}
}

func settleBurstReportsUnderChurn(
	t *testing.T,
	c context.Context,
	diagNS, nodeName string,
	burstJob *batchv1.Job,
) {
	t.Helper()
	var stopHammer atomic.Bool
	hammerDone := make(chan struct{})
	go func() {
		defer close(hammerDone)
		for i := 0; !stopHammer.Load() && i < 15; i++ {
			var cur corev1.Node
			if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: nodeName}, &cur); err == nil {
				orig := cur.DeepCopy()
				if cur.Annotations == nil {
					cur.Annotations = map[string]string{}
				}
				cur.Annotations["e2e.test/churn"] = fmt.Sprintf("%d", i)
				_ = suiteEnv.k8s.Patch(context.Background(), &cur, client.MergeFrom(orig))
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()

	completeDiagJobWithPod(t, burstJob, nodeName)
	waitUntil(t, 15*time.Second, "all 12 burst reports settled Cleared with 0 finalizers", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &cur); err != nil {
			return false
		}
		if nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		for i := range 12 {
			var r nhv1alpha1.NodeReport
			if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: fmt.Sprintf("e2e-conc-burst-%02d", i)}, &r); err != nil {
				return false
			}
			if r.Status.Phase != nhv1alpha1.ReportPhaseCleared ||
				controllerutil.ContainsFinalizer(&r, nodehealth.ReportFinalizer) {
				return false
			}
		}
		return true
	})
	stopHammer.Store(true)
	<-hammerDone

	var finalJobs batchv1.JobList
	if err := suiteEnv.k8s.List(c, &finalJobs, client.InNamespace(diagNS),
		client.MatchingLabels{nodehealth.NodeLabel: nodeName}); err != nil {
		t.Fatal(err)
	}
	if len(finalJobs.Items) != 1 {
		t.Fatalf("expected strictly 1 Job for 12 concurrent reports, got %d", len(finalJobs.Items))
	}
}

func verifySpoofAndStaleEventRejection(t *testing.T, c context.Context, allowedNS, evilNS, nodeName string) {
	t.Helper()
	now := time.Now().UTC()
	spoof := &eventsv1.Event{
		Namespace: evilNS, Name: "e2e-conc-spoof",
		EventTime:           metav1.NewMicroTime(now),
		Type:                corev1.EventTypeWarning,
		Reason:              nodehealth.SuspectedNodeFaultEventReason,
		Action:              "ReportSuspected",
		ReportingController: "attacker",
		ReportingInstance:   "attacker-0",
		Regarding: corev1.ObjectReference{
			Kind: e2eKindTrainTask, Namespace: allowedNS, Name: "spoof-task",
		},
		Related: &corev1.ObjectReference{APIVersion: "v1", Kind: e2eKindNode, Name: nodeName},
		Note:    "node=" + nodeName + " reason=NCCLTimeout: spoof",
	}
	stale := &eventsv1.Event{
		Namespace: allowedNS, Name: "e2e-conc-stale",
		EventTime:           metav1.NewMicroTime(now.Add(-2 * time.Hour)),
		Type:                corev1.EventTypeWarning,
		Reason:              nodehealth.SuspectedNodeFaultEventReason,
		Action:              "ReportSuspected",
		ReportingController: "training",
		ReportingInstance:   "training-0",
		Regarding: corev1.ObjectReference{
			Kind: e2eKindTrainTask, Namespace: allowedNS, Name: "stale-task",
		},
		Related: &corev1.ObjectReference{APIVersion: "v1", Kind: e2eKindNode, Name: nodeName},
		Note:    "node=" + nodeName + " reason=NCCLTimeout: stale",
	}
	for _, ev := range []*eventsv1.Event{spoof, stale} {
		if err := suiteEnv.k8s.Create(c, ev); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(600 * time.Millisecond)
	var reps nhv1alpha1.NodeReportList
	if err := suiteEnv.k8s.List(c, &reps); err != nil {
		t.Fatal(err)
	}
	for i := range reps.Items {
		r := &reps.Items[i]
		if r.Spec.TaskRef == allowedNS+"/spoof-task" || r.Spec.TaskRef == allowedNS+"/stale-task" {
			t.Fatalf("spoofed/stale event bypassed EventBridge guard: %+v", r)
		}
	}
}

func countTaintedNodes(t *testing.T, names []string) (unhealthy, suspected int) {
	t.Helper()
	for _, name := range names {
		var n corev1.Node
		if err := suiteEnv.k8s.Get(context.Background(), types.NamespacedName{Name: name}, &n); err != nil {
			t.Fatalf("get node %s: %v", name, err)
		}
		if nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) {
			unhealthy++
		}
		if nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) {
			suspected++
		}
	}
	return unhealthy, suspected
}
