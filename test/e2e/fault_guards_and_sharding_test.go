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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

func TestE2E_CooldownFlappingDryRunDrainTimeoutAndMultiShard(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	t.Run("cooldown_flapping_dryrun_and_drain_timeout", runCooldownFlappingDryRunAndDrainTimeout)
	t.Run("active_active_multi_shard_subprocesses", runMultiShardSubprocesses)
}

func runCooldownFlappingDryRunAndDrainTimeout(t *testing.T) {
	const (
		suite      = "guards-all"
		diagNS     = "e2e-grd-diag"
		workNS     = "e2e-grd-work"
		polMain    = "e2e-grd-main-pol"
		polDry     = "e2e-grd-dry-pol"
		polDrain   = "e2e-grd-drain-pol"
		grdPoolKey = "grd-pool"
		grdMainVal = "main"
		coolNode   = "e2e-grd-cool"
		flapNode   = "e2e-grd-flap"
		dryNodeNm  = "e2e-grd-dry"
		dtoNodeNm  = "e2e-grd-dto"
	)
	ensureNamespace(t, diagNS)
	ensureNamespace(t, workNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
		deletePodsInNamespace(workNS)
	})

	wh := newWebhookSink(t, "", "")
	c := testCtx(t)

	nowStr := time.Now().UTC().Format(time.RFC3339)
	unhealthyTaint := corev1.Taint{
		Key:    nodehealth.DefaultUnhealthyTaintKey,
		Value:  nodehealth.TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	}

	// Node 1: in diagnosticCooldown (last-cleared-at=now)
	createReadyNode(t, coolNode, nodeOpts{
		suite:       suite,
		extraLabels: map[string]string{grdPoolKey: grdMainVal},
		annotations: map[string]string{nodehealth.LastClearedAtAnnotation: nowStr},
	})
	// Node 2: reached flapping threshold (2 recent clears within 24h)
	createReadyNode(t, flapNode, nodeOpts{
		suite:       suite,
		extraLabels: map[string]string{grdPoolKey: grdMainVal},
		annotations: map[string]string{
			nodehealth.DiagHistoryAnnotation: nowStr + "," + nowStr,
		},
	})
	// Node 3: DryRun shadow pool
	createReadyNode(t, dryNodeNm, nodeOpts{
		suite:       suite,
		extraLabels: map[string]string{grdPoolKey: "dry"},
	})
	// Node 4: DrainTimeout with PDB-blocked Pod (must mark Timeout WITHOUT force-deleting Pod!)
	createReadyNode(t, dtoNodeNm, nodeOpts{
		suite:       suite,
		extraLabels: map[string]string{grdPoolKey: "drain"},
		taints:      []corev1.Taint{unhealthyTaint},
	})
	for _, n := range []string{coolNode, flapNode, dryNodeNm, dtoNodeNm} {
		nc := n
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
	}

	// Seed PDB-blocked Pod on dtoNodeNm.
	pdbPod := &corev1.Pod{
		Name: "grd-dto-pod", Namespace: workNS, Labels: map[string]string{e2eLabelApp: "grd-dto"},
		Spec: corev1.PodSpec{
			NodeName: dtoNodeNm, Containers: []corev1.Container{{Name: "c", Image: e2eImgBusybox}},
		},
	}
	if err := suiteEnv.k8s.Create(c, pdbPod); err != nil {
		t.Fatal(err)
	}
	pdbPod.Status.Phase = corev1.PodRunning
	pdbPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := suiteEnv.k8s.Status().Update(c, pdbPod); err != nil {
		t.Fatal(err)
	}
	createBlockingPDB(t, workNS, "grd-dto-pdb", "grd-dto")

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polMain,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     300,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{grdPoolKey: grdMainVal}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(2))},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(1)),
			},
			Cooldown: &nhv1alpha1.CooldownSpec{
				DiagnosticCooldown:      &metav1.Duration{Duration: time.Hour},
				FlappingWindow:          &metav1.Duration{Duration: 24 * time.Hour},
				MaxDiagnosticsPerWindow: new(int32(2)),
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: e2eProfileBasic,
				Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: e2eProfileBasic, Image: e2eDefaultDiagImage}},
			},
		},
	})
	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polDry,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            300,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{grdPoolKey: "dry"}},
			UnhealthyConditions: []string{e2eCondGPUXid},
			DryRun:              new(true),
			Budget:              &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(1))},
		},
	})
	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polDrain,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     300,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{grdPoolKey: "drain"}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(1))},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:        new(true),
				Timeout:        &metav1.Duration{Duration: 2 * time.Second},
				SkipNamespaces: []string{e2eNSKubeSystem, diagNS},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:        "mgr-guards",
		suite:       suite,
		diagNS:      diagNS,
		webhookSink: wh,
		enableDrain: true,
	})

	// 1) Cooldown skips quarantine and settles Cleared(InCooldown).
	coolRep := &nhv1alpha1.NodeReport{
		Name: "e2e-grd-cool-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: coolNode, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ml/c1", Reason: e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, coolRep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "cooldown report settled Cleared(InCooldown) without tainting node", func() bool {
		var r nhv1alpha1.NodeReport
		var n corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: coolRep.Name}, &r) != nil ||
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: coolNode}, &n) != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseCleared &&
			strings.Contains(r.Status.Message, "cooldown") &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey)
	})

	// 2) Flapping skips auto-quarantine and emits NodeFlappingDetected webhook.
	flapRep := &nhv1alpha1.NodeReport{
		Name: "e2e-grd-flap-rep",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: flapNode, Severity: nhv1alpha1.SeveritySuspected, TaskRef: "ml/f1", Reason: e2ePassReason,
		},
	}
	if err := suiteEnv.k8s.Create(c, flapRep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "flapping report settled Cleared and emitted NodeFlappingDetected", func() bool {
		var r nhv1alpha1.NodeReport
		var n corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: flapRep.Name}, &r) != nil ||
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: flapNode}, &n) != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseCleared &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			wh.HasEvent(notify.EventNodeFlappingDetected, flapNode)
	})

	// 3) DryRun records dry_run metric without applying any taint!
	setNodeCondition(t, dryNodeNm, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "dry xid")
	waitUntil(t, 10*time.Second, "dry-run increments dry_run metric without tainting "+dryNodeNm, func() bool {
		v, ok := metricValue(mgr.proc.scrapeMetrics(), "nodehealth_quarantine_actions_total",
			map[string]string{"layer": "L1", e2eKeyAction: "taint_unhealthy", "dry_run": e2eBoolTrue})
		return ok && v >= 1
	})
	var dryNode corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: dryNodeNm}, &dryNode); err != nil {
		t.Fatal(err)
	}
	if nodehealth.HasTaint(&dryNode, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("dry-run policy must NEVER apply unhealthy taint")
	}

	// 4) DrainTimeout marks DrainState=Timeout & emits NodeDrainTimeout WITHOUT force-deleting PDB pod!
	verifyGuardDrainTimeout(t, c, wh, workNS, dtoNodeNm, pdbPod.Name)

	mgr.proc.gracefulStop()
	assertNoActiveJobsInNamespace(t, diagNS)
}

func verifyGuardDrainTimeout(
	t *testing.T,
	c context.Context,
	wh *webhookSink,
	workNS, dtoNodeNm, pdbPodName string,
) {
	t.Helper()
	waitUntil(t, 15*time.Second, dtoNodeNm+" enters Draining", func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: dtoNodeNm}, &n) == nil &&
			n.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDraining
	})
	var dtoNode corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: dtoNodeNm}, &dtoNode); err != nil {
		t.Fatal(err)
	}
	origDTO := dtoNode.DeepCopy()
	dtoNode.Annotations[nodehealth.DrainStartedAtAnnotation] = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
	dtoNode.Annotations[nodehealth.ExemptAnnotation] = "false"
	if err := suiteEnv.k8s.Patch(c, &dtoNode, client.MergeFrom(origDTO)); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "DrainTimeout marked and webhook emitted while keeping PDB pod", func() bool {
		var n corev1.Node
		if suiteEnv.k8s.Get(c, types.NamespacedName{Name: dtoNodeNm}, &n) != nil {
			return false
		}
		return n.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateTimeout &&
			wh.HasEvent(notify.EventNodeDrainTimeout, dtoNodeNm)
	})
	var stillAlive corev1.Pod
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: workNS, Name: pdbPodName}, &stillAlive); err != nil ||
		!stillAlive.DeletionTimestamp.IsZero() {
		t.Fatalf("DrainTimeout must NEVER force-delete PDB-protected pod, err=%v del=%v",
			err, stillAlive.DeletionTimestamp)
	}
}

func runMultiShardSubprocesses(t *testing.T) {
	const (
		suite   = "multi-shard-bin"
		diagNS  = "e2e-ms-diag"
		polName = "e2e-ms-policy"
	)
	ensureNamespace(t, diagNS)
	c := testCtx(t)

	s0 := nodehealth.ShardConfig{ID: 0, Count: 2}
	s1 := nodehealth.ShardConfig{ID: 1, Count: 2}
	var node0, node1 string
	for i := range 100 {
		cand := fmt.Sprintf("e2e-ms-gpu-%02d", i)
		if node0 == "" && s0.OwnsNode(cand) {
			node0 = cand
		}
		if node1 == "" && s1.OwnsNode(cand) {
			node1 = cand
		}
		if node0 != "" && node1 != "" {
			break
		}
	}
	if node0 == "" || node1 == "" {
		t.Fatal("failed to find node names for shard 0 and shard 1")
	}

	createReadyNode(t, node0, nodeOpts{suite: suite})
	createReadyNode(t, node1, nodeOpts{suite: suite})
	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            300,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			UnhealthyConditions: []string{e2eCondGPUXid},
			Budget:              &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(2))},
		},
	})

	mgr0 := startNodeHealthManager(t, managerLaunchOpts{
		name: "mgr-shard-0", suite: suite, diagNS: diagNS, shardID: 0, shardCount: 2,
	})
	mgr1 := startNodeHealthManager(t, managerLaunchOpts{
		name: "mgr-shard-1", suite: suite, diagNS: diagNS, shardID: 1, shardCount: 2,
	})

	setNodeCondition(t, node0, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "s0 fault")
	setNodeCondition(t, node1, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "s1 fault")

	waitUntil(t, 15*time.Second, "shard 0 quarantines node0 and shard 1 quarantines node1", func() bool {
		var g0, g1 corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: node0}, &g0) == nil &&
			suiteEnv.k8s.Get(c, types.NamespacedName{Name: node1}, &g1) == nil &&
			nodehealth.HasTaint(&g0, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.HasTaint(&g1, nodehealth.DefaultUnhealthyTaintKey)
	})

	mgr0.proc.gracefulStop()
	mgr1.proc.gracefulStop()
}
