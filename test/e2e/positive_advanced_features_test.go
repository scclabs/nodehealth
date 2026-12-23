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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

func TestE2E_RealAdmissionWebhookDrainPreGraceFailoverAndRefill(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite        = "adv-failover"
		diagNS       = "e2e-adv-fo-diag"
		workNS       = "e2e-adv-fo-work"
		polName      = "e2e-adv-fo-policy"
		mwcName      = "e2e-adv-fo-webhook"
		foNode1      = "e2e-fo-n1"
		foNode2      = "e2e-fo-n2"
		foNode3      = "e2e-fo-n3"
		foSpare1     = "e2e-fo-spare-1"
		highPrioName = "e2e-fo-high-prio"
		lowPrioName  = "e2e-fo-low-prio"
	)
	ensureNamespace(t, diagNS)
	ensurePriorityClass(t, highPrioName, 500)
	ensurePriorityClass(t, lowPrioName, 10)
	workNSObj := &corev1.Namespace{
		Name:   workNS,
		Labels: map[string]string{"e2e-webhook-scope": suite},
	}
	if err := suiteEnv.k8s.Create(context.Background(), workNSObj); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create work namespace: %v", err)
	}
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
		deleteJobsInNamespace(workNS)
		deletePodsInNamespace(workNS)
	})

	whSink := newWebhookSink(t, "adv-fo-secret", "")
	certDir := t.TempDir()
	caPEM := generateWebhookCerts(t, certDir)
	c := testCtx(t)

	standbyTaint := corev1.Taint{
		Key:    nodehealth.DefaultStandbyTaintKey,
		Value:  nodehealth.TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	}
	createReadyNode(t, foNode1, nodeOpts{suite: suite, zone: e2eZoneAZ1})
	createReadyNode(t, foNode2, nodeOpts{suite: suite, zone: e2eZoneAZ1})
	createReadyNode(t, foNode3, nodeOpts{suite: suite, zone: e2eZoneAZ1})
	createReadyNode(t, foSpare1, nodeOpts{suite: suite, zone: e2eZoneAZ1, taints: []corev1.Taint{standbyTaint}})
	for _, n := range []string{foNode1, foNode2, foNode3, foSpare1} {
		nc := n
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })
	}

	minPrio := int32(100)
	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            200,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			UnhealthyConditions: []string{e2eCondGPUXid},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(100)),
				MinAllowed:          new(int32(4)),
			},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:             new(true),
				Timeout:             &metav1.Duration{Duration: 2 * time.Minute},
				PreDrainGracePeriod: &metav1.Duration{Duration: 2 * time.Second},
				SkipNamespaces:      []string{e2eNSKubeSystem, diagNS},
			},
			Failover: &nhv1alpha1.FailoverSpec{
				StandbyTargetPerTopology: new(int32(1)),
				MinWorkloadPriority:      &minPrio,
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: e2eProfileBasic,
				Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: e2eProfileBasic, Image: e2eDefaultDiagImage}},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                   "mgr-adv-fo",
		suite:                  suite,
		diagNS:                 diagNS,
		webhookSink:            whSink,
		enableDrain:            true,
		enableFailover:         true,
		enableFailoverWebhook:  true,
		failoverWebhookCertDir: certDir,
		failoverReservationTTL: 5 * time.Minute,
	})
	registerFailoverMutatingWebhook(t, mwcName, mgr.webhookPort, caPEM, suite)

	highPod, wantID := verifyFailoverWebhookMutations(t, c, workNS, foNode1, highPrioName)
	verifyFailoverDrainReserveAndClaim(t, c, whSink, workNS, foNode1, foSpare1, highPrioName, highPod.Name, wantID)
	verifyFailoverRefillAndPriorityGate(t, c, diagNS, workNS, foNode1, foNode2, lowPrioName)

	mgr.proc.gracefulStop()
}

func verifyFailoverWebhookMutations(
	t *testing.T,
	c context.Context,
	workNS, nodeName, highPrioName string,
) (*corev1.Pod, string) {
	t.Helper()
	gpuQty := resource.MustParse("8")
	highPod := &corev1.Pod{
		Name:      "train-high-r1-0",
		Namespace: workNS,
		Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-high"},
		Spec: corev1.PodSpec{
			NodeName:          nodeName,
			PriorityClassName: highPrioName,
			Containers: []corev1.Container{{
				Name:  e2eContainerTrainer,
				Image: e2eImgBusybox136,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{e2eGPUResourceName: gpuQty},
					Limits:   corev1.ResourceList{e2eGPUResourceName: gpuQty},
				},
			}},
		},
	}
	if err := suiteEnv.k8s.Create(c, highPod); err != nil {
		t.Fatalf("create high-priority GPU pod through mutating webhook: %v", err)
	}
	wantID := nodehealth.DeriveFailoverID(highPod, nil)
	if !podHasReservedToleration(highPod, wantID) {
		t.Fatalf("expected real MutatingWebhookConfiguration to inject reserved-for=%s, got tolerations=%+v",
			wantID, highPod.Spec.Tolerations)
	}
	highPod.Status.Phase = corev1.PodRunning
	if err := suiteEnv.k8s.Status().Update(c, highPod); err != nil {
		t.Fatal(err)
	}

	// Verify Job template mutating webhook (/mutate-failover-template) and opt-out.
	gpuJob := &batchv1.Job{
		Name: "train-tpl-job", Namespace: workNS,
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-tpl"},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:  e2eContainerTrainer,
						Image: e2eImgBusybox136,
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{e2eGPUResourceName: gpuQty},
						},
					}},
				},
			},
		},
	}
	if err := suiteEnv.k8s.Create(c, gpuJob); err != nil {
		t.Fatalf("create GPU Job through template webhook: %v", err)
	}
	if len(gpuJob.Spec.Template.Spec.Tolerations) == 0 ||
		gpuJob.Spec.Template.Spec.Tolerations[0].Key != nodehealth.DefaultReservedTaintKey {
		t.Fatalf("expected Job template mutated with reserved-for toleration, got %+v",
			gpuJob.Spec.Template.Spec.Tolerations)
	}

	optOutJob := &batchv1.Job{
		Name:      "train-tpl-optout",
		Namespace: workNS,
		Labels:    map[string]string{nodehealth.FailoverEligibleLabel: "false"},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-optout"},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:  e2eContainerTrainer,
						Image: e2eImgBusybox136,
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{e2eGPUResourceName: gpuQty},
						},
					}},
				},
			},
		},
	}
	if err := suiteEnv.k8s.Create(c, optOutJob); err != nil {
		t.Fatalf("create opt-out Job: %v", err)
	}
	if len(optOutJob.Spec.Template.Spec.Tolerations) != 0 {
		t.Fatalf("expected opted-out Job NOT mutated, got %+v", optOutJob.Spec.Template.Spec.Tolerations)
	}
	return highPod, wantID
}

func verifyFailoverDrainReserveAndClaim(
	t *testing.T,
	c context.Context,
	whSink *webhookSink,
	workNS, foNode1, foSpare1, highPrioName, highPodName, wantID string,
) {
	t.Helper()
	pdbPod := &corev1.Pod{
		Name: "fo-pdb-pod", Namespace: workNS, Labels: map[string]string{e2eLabelApp: "fo-pdb"},
		Spec: corev1.PodSpec{
			NodeName: foNode1, Containers: []corev1.Container{{Name: "c", Image: e2eImgBusybox}},
		},
	}
	noDrainPod := &corev1.Pod{
		Name:        "fo-nodrain-pod",
		Namespace:   workNS,
		Annotations: map[string]string{nodehealth.NoDrainPodAnnotation: e2eBoolTrue},
		Spec: corev1.PodSpec{
			NodeName: foNode1, Containers: []corev1.Container{{Name: "c", Image: e2eImgBusybox}},
		},
	}
	for _, p := range []*corev1.Pod{pdbPod, noDrainPod} {
		if err := suiteEnv.k8s.Create(c, p); err != nil {
			t.Fatal(err)
		}
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		if err := suiteEnv.k8s.Status().Update(c, p); err != nil {
			t.Fatal(err)
		}
	}
	createBlockingPDB(t, workNS, "fo-pdb", "fo-pdb")

	// Trigger L1 fault on foNode1 -> PreDrainWait -> Draining (evicts highPod, respects PDB & no-drain)
	// AND reserves foSpare1 for train-high!
	setNodeCondition(t, foNode1, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "Xid 79")

	waitUntil(t, 15*time.Second, "PreDrainPending webhook, spare reserved, and highPod evicted", func() bool {
		var sp corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: foSpare1}, &sp); err != nil {
			return false
		}
		val, reserved := nodehealth.TaintValue(&sp, nodehealth.DefaultReservedTaintKey)
		if !reserved || val != wantID {
			return false
		}
		var hp corev1.Pod
		errHP := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: workNS, Name: highPodName}, &hp)
		evicted := apierrors.IsNotFound(errHP) || (errHP == nil && !hp.DeletionTimestamp.IsZero())
		return evicted && whSink.HasEvent(notify.EventNodeDrainPending, foNode1)
	})

	// Confirm PDB-protected and no-drain pods were NOT evicted.
	for _, keep := range []string{pdbPod.Name, noDrainPod.Name} {
		var p corev1.Pod
		err := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: workNS, Name: keep}, &p)
		if err != nil || !p.DeletionTimestamp.IsZero() {
			t.Fatalf("expected protected pod %s untouched, err=%v del=%v", keep, err, p.DeletionTimestamp)
		}
	}

	// Round-2 Pod of train-high lands on foSpare1 (mutated by real webhook) -> reservation claimed!
	gpuQty := resource.MustParse("8")
	round2Pod := &corev1.Pod{
		Name:      "train-high-r2-0",
		Namespace: workNS,
		Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-high"},
		Spec: corev1.PodSpec{
			NodeName:          foSpare1,
			PriorityClassName: highPrioName,
			Containers: []corev1.Container{{
				Name:  e2eContainerTrainer,
				Image: e2eImgBusybox136,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{e2eGPUResourceName: gpuQty},
					Limits:   corev1.ResourceList{e2eGPUResourceName: gpuQty},
				},
			}},
		},
	}
	if err := suiteEnv.k8s.Create(c, round2Pod); err != nil {
		t.Fatal(err)
	}
	if !podHasReservedToleration(round2Pod, wantID) {
		t.Fatalf("expected round-2 pod mutated with %s", wantID)
	}
	round2Pod.Status.Phase = corev1.PodRunning
	if err := suiteEnv.k8s.Status().Update(c, round2Pod); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "spare claimed and reservation taint cleared", func() bool {
		var sp corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: foSpare1}, &sp); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&sp, nodehealth.DefaultReservedTaintKey) &&
			!nodehealth.HasTaint(&sp, nodehealth.DefaultStandbyTaintKey)
	})
}

func verifyFailoverRefillAndPriorityGate(
	t *testing.T,
	c context.Context,
	diagNS, workNS, foNode1, foNode2, lowPrioName string,
) {
	t.Helper()
	// Repair foNode1 and run Verify -> clears node-unhealthy AND atomically refills standby=true!
	setNodeCondition(t, foNode1, "GPUXidError", corev1.ConditionFalse, time.Now(), "repaired")
	verifyRep := &nhv1alpha1.NodeReport{
		Name: "e2e-fo-verify-refill",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: foNode1,
			Action:   nhv1alpha1.ActionVerify,
			Reason:   e2eReasonPostRepair,
		},
	}
	if err := suiteEnv.k8s.Create(c, verifyRep); err != nil {
		t.Fatal(err)
	}
	var vJob *batchv1.Job
	waitUntil(t, 15*time.Second, "verify Job created for "+foNode1, func() bool {
		j, ok := findDiagJobForNode(diagNS, foNode1)
		if ok {
			vJob = j
		}
		return ok
	})
	completeDiagJobWithPod(t, vJob, foNode1)

	waitUntil(t, 15*time.Second, "node cleared unhealthy and atomically refilled standby=true", func() bool {
		var n corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: foNode1}, &n); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.HasTaint(&n, nodehealth.DefaultStandbyTaintKey)
	})

	// Priority gating: low-priority workload (priority=10 < minWorkloadPriority=100) on foNode2
	// must NOT steal the refilled standby node foNode1!
	gpuQty := resource.MustParse("8")
	lowPod := &corev1.Pod{
		Name:      "train-low-r1-0",
		Namespace: workNS,
		Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "train-low"},
		Spec: corev1.PodSpec{
			NodeName:          foNode2,
			PriorityClassName: lowPrioName,
			Containers: []corev1.Container{{
				Name:  e2eContainerTrainer,
				Image: e2eImgBusybox136,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{e2eGPUResourceName: gpuQty},
					Limits:   corev1.ResourceList{e2eGPUResourceName: gpuQty},
				},
			}},
		},
	}
	if err := suiteEnv.k8s.Create(c, lowPod); err != nil {
		t.Fatal(err)
	}
	lowPod.Status.Phase = corev1.PodRunning
	if err := suiteEnv.k8s.Status().Update(c, lowPod); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	setNodeCondition(t, foNode2, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "Xid 48")

	waitUntil(t, 15*time.Second, "low-priority workload marked failover-allocated=*:none", func() bool {
		var n2, n1 corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: foNode2}, &n2); err != nil {
			return false
		}
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: foNode1}, &n1); err != nil {
			return false
		}
		return strings.HasSuffix(n2.Annotations[nodehealth.FailoverAllocatedAnnotation], ":none") &&
			nodehealth.HasTaint(&n1, nodehealth.DefaultStandbyTaintKey) &&
			!nodehealth.HasTaint(&n1, nodehealth.DefaultReservedTaintKey)
	})
}

func podHasReservedToleration(p *corev1.Pod, wantID string) bool {
	for _, tol := range p.Spec.Tolerations {
		if tol.Key == nodehealth.DefaultReservedTaintKey &&
			tol.Operator == corev1.TolerationOpEqual &&
			tol.Value == wantID &&
			tol.Effect == corev1.TaintEffectNoSchedule {
			return true
		}
	}
	return false
}

func TestE2E_TieredRemediationLadderRecoveryAndExhaustion(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite    = "adv-remediation"
		diagNS   = "e2e-adv-rem-diag"
		workNS   = "e2e-adv-rem-work"
		polName  = "e2e-adv-rem-policy"
		remNode1 = "e2e-rem-n1"
		remNode2 = "e2e-rem-n2"
		remNode3 = "e2e-rem-n3"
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

	for _, n := range []string{remNode1, remNode2, remNode3} {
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
			AutoClearHealthy:    new(true),
			Budget:              &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(3))},
			Drain: &nhv1alpha1.DrainSpec{
				Enabled:        new(true),
				Timeout:        &metav1.Duration{Duration: 2 * time.Minute},
				SkipNamespaces: []string{e2eNSKubeSystem, diagNS},
			},
			Remediation: &nhv1alpha1.RemediationSpec{
				Enabled:                       new(true),
				RequireDrained:                new(true),
				MaxConcurrent:                 new(int32(1)),
				MaxAttemptsPerWindow:          new(int32(3)),
				Window:                        &metav1.Duration{Duration: 24 * time.Hour},
				TriggerVerifyAfterRemediation: new(true),
				Steps: []nhv1alpha1.RemediationStep{
					{Action: nhv1alpha1.RemediationActionGPUReset, Timeout: &metav1.Duration{Duration: 3 * time.Second}},
					{Action: nhv1alpha1.RemediationActionNodeReboot, Timeout: &metav1.Duration{Duration: 5 * time.Second}},
				},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: e2eProfileBasic,
				Profiles:       []nhv1alpha1.DiagnosticProfile{{Name: e2eProfileBasic, Image: e2eDefaultDiagImage}},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:              "mgr-adv-rem",
		suite:             suite,
		diagNS:            diagNS,
		webhookSink:       wh,
		enableDrain:       true,
		enableRemediation: true,
	})

	// Place an evictable Pod on remNode1 so drain runs before remediation.
	wPod := &corev1.Pod{
		Name: "rem-workload-pod", Namespace: workNS,
		Spec: corev1.PodSpec{
			NodeName: remNode1, Containers: []corev1.Container{{Name: "c", Image: e2eImgBusybox}},
		},
	}
	if err := suiteEnv.k8s.Create(c, wPod); err != nil {
		t.Fatal(err)
	}
	wPod.Status.Phase = corev1.PodRunning
	if err := suiteEnv.k8s.Status().Update(c, wPod); err != nil {
		t.Fatal(err)
	}

	// Fault remNode1 -> Drain evicts pod -> finalize pod -> Drained -> GPUReset Requested!
	setNodeCondition(t, remNode1, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "Xid 31")
	waitUntil(t, 15*time.Second, "rem-workload-pod evicted", func() bool {
		var p corev1.Pod
		err := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: workNS, Name: wPod.Name}, &p)
		return apierrors.IsNotFound(err) || (err == nil && !p.DeletionTimestamp.IsZero())
	})
	_ = suiteEnv.k8s.Delete(c, wPod, client.GracePeriodSeconds(0))

	waitUntil(t, 15*time.Second, "remNode1 drained and GPUReset requested", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: remNode1}, &cur); err != nil {
			return false
		}
		return cur.Annotations[nodehealth.DrainStateAnnotation] == nodehealth.DrainStateDrained &&
			cur.Annotations[nodehealth.RemediationActionAnnotation] == string(nhv1alpha1.RemediationActionGPUReset) &&
			cur.Annotations[nodehealth.RemediationStateAnnotation] == nodehealth.RemediationStateRequested &&
			wh.HasEvent(notify.EventNodeRemediationRequested, remNode1)
	})

	// External agent clears Xid condition and marks GPUReset Succeeded -> auto Verify -> passes -> clean!
	setNodeCondition(t, remNode1, "GPUXidError", corev1.ConditionFalse, time.Now(), "reset ok")
	patchNodeAnnotation(t, c, remNode1, nodehealth.RemediationStateAnnotation, nodehealth.RemediationStateSucceeded)

	var remVerifyJob *batchv1.Job
	waitUntil(t, 15*time.Second, "remediation creates Verify report and Job for "+remNode1, func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: remNode1}, &cur); err != nil {
			return false
		}
		if cur.Annotations[nodehealth.RemediationStateAnnotation] != nodehealth.RemediationStateVerifying {
			return false
		}
		j, ok := findDiagJobForNode(diagNS, remNode1)
		if ok {
			remVerifyJob = j
		}
		return ok
	})
	completeDiagJobWithPod(t, remVerifyJob, remNode1)

	waitUntil(t, 15*time.Second, "remNode1 cleared unhealthy and transient annotations with history kept", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: remNode1}, &cur); err != nil {
			return false
		}
		return !nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			cur.Annotations[nodehealth.RemediationStateAnnotation] == "" &&
			cur.Annotations[nodehealth.RemediationActionAnnotation] == "" &&
			cur.Annotations[nodehealth.RemediationHistoryAnnotation] != ""
	})

	// Path B on remNode2: Step 0 GPUReset times out (3s) -> advances to Step 1 NodeReboot ->
	// agent marks Failed -> Exhausted + repair-required=true + NodeRepairRequired webhook!
	setNodeCondition(t, remNode2, "GPUXidError", corev1.ConditionTrue, time.Now().Add(-time.Minute), "Xid 79")
	waitUntil(t, 15*time.Second, "remNode2 advances past GPUReset timeout to NodeReboot", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: remNode2}, &cur); err != nil {
			return false
		}
		return cur.Annotations[nodehealth.RemediationActionAnnotation] == string(nhv1alpha1.RemediationActionNodeReboot) &&
			cur.Annotations[nodehealth.RemediationStepAnnotation] == "1"
	})

	patchNodeAnnotation(t, c, remNode2, nodehealth.RemediationStateAnnotation, nodehealth.RemediationStateFailed)
	waitUntil(t, 15*time.Second, "remNode2 exhausted -> repair-required=true + NodeRepairRequired webhook", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: remNode2}, &cur); err != nil {
			return false
		}
		return cur.Annotations[nodehealth.RemediationStateAnnotation] == nodehealth.RemediationStateExhausted &&
			cur.Annotations[nodehealth.RepairRequiredAnnotation] == e2eBoolTrue &&
			wh.HasEvent(notify.EventNodeRepairRequired, remNode2)
	})

	// Even if GPUXidError recovers, autoClearHealthy MUST NOT clear unhealthy taint while repair-required=true!
	setNodeCondition(t, remNode2, "GPUXidError", corev1.ConditionFalse, time.Now(), "transient clear")
	time.Sleep(500 * time.Millisecond)
	var checkN2 corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: remNode2}, &checkN2); err != nil {
		t.Fatal(err)
	}
	if !nodehealth.HasTaint(&checkN2, nodehealth.DefaultUnhealthyTaintKey) {
		t.Fatal("autoClearHealthy must NOT strip unhealthy taint while repair-required=true")
	}

	mgr.proc.gracefulStop()
}

func TestE2E_GoldenPeerDiagnosticLifecycleAndFallbacks(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite       = "adv-goldenpeer"
		diagNS      = "e2e-adv-gp-diag"
		polName     = "e2e-adv-gp-policy"
		gpTarget    = "e2e-gp-target"
		gpSpare     = "e2e-gp-spare"
		gpLocalProf = "gp-local-fallback"
		gpStrictRsn = "RDMAStrictPeer"
	)
	ensureNamespace(t, diagNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
	})
	c := testCtx(t)

	standbyTaint := corev1.Taint{
		Key:    nodehealth.DefaultStandbyTaintKey,
		Value:  nodehealth.TaintValueTrue,
		Effect: corev1.TaintEffectNoSchedule,
	}
	createReadyNode(t, gpTarget, nodeOpts{suite: suite, zone: e2eZoneAZ1})
	createReadyNode(t, gpSpare, nodeOpts{suite: suite, zone: e2eZoneAZ1, taints: []corev1.Taint{standbyTaint}})
	t.Cleanup(func() {
		forceDeleteReportsForNode(gpTarget)
		forceDeleteReportsForNode(gpSpare)
	})

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     300,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(100)), MinAllowed: new(int32(2))},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: gpLocalProf,
				Profiles: []nhv1alpha1.DiagnosticProfile{
					{
						Name:             gpLocalProf,
						MatchReasons:     []string{"RDMALocalFallback"},
						Image:            e2eDefaultDiagImage,
						PeerMode:         e2ePeerModeGolden,
						PeerFallbackMode: "FallbackLocal",
						PeerPort:         19515,
					},
					{
						Name:             "gp-strict-inconclusive",
						MatchReasons:     []string{gpStrictRsn},
						Image:            e2eDefaultDiagImage,
						PeerMode:         e2ePeerModeGolden,
						PeerFallbackMode: "Inconclusive",
						PeerPort:         19615,
					},
				},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:           "mgr-adv-gp",
		suite:          suite,
		diagNS:         diagNS,
		enableFailover: true,
	})

	// 1. Happy path: GoldenPeer responder Job launches on gpSpare -> Pod Running with IP ->
	//    target Job receives RDMA_TEST_MODE=responder & RDMA_RESPONDER_HOST=10.200.0.42 ->
	//    target Job succeeds -> peer Job deleted and lease released!
	rep := &nhv1alpha1.NodeReport{
		Name: "e2e-gp-rep-1",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: gpTarget,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   gpStrictRsn,
		},
	}
	if err := suiteEnv.k8s.Create(c, rep); err != nil {
		t.Fatal(err)
	}

	peerJobName := nodehealth.GoldenPeerJobName(rep.Name)
	var peerJob batchv1.Job
	waitUntil(t, 15*time.Second, "GoldenPeer responder Job created on standby node", func() bool {
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: peerJobName}, &peerJob); err != nil {
			return false
		}
		return peerJob.Annotations[nodehealth.GoldenPeerNodeAnnotation] == gpSpare
	})

	// Simulate responder Pod starting and receiving PodIP.
	peerPod := createDiagPodForJob(t, &peerJob, gpSpare)
	peerPod.Status.Phase = corev1.PodRunning
	peerPod.Status.PodIP = "10.200.0.42"
	if err := suiteEnv.k8s.Status().Update(c, peerPod); err != nil {
		t.Fatal(err)
	}

	var targetJob *batchv1.Job
	waitUntil(t, 15*time.Second, "target Job launched with GoldenPeer responder env", func() bool {
		j, ok := findDiagJobForNode(diagNS, gpTarget)
		if ok {
			targetJob = j
		}
		return ok
	})
	envMap := make(map[string]string)
	for _, ev := range targetJob.Spec.Template.Spec.Containers[0].Env {
		envMap[ev.Name] = ev.Value
	}
	if envMap["RDMA_TEST_MODE"] != "responder" || envMap["RDMA_RESPONDER_HOST"] != "10.200.0.42" ||
		envMap["RDMA_PORT_BASE"] != "19615" || envMap["DIAG_GOLDEN_PEER_NODE"] != gpSpare {
		t.Fatalf("unexpected GoldenPeer target env: %+v", envMap)
	}

	completeDiagJobWithPod(t, targetJob, gpTarget)
	waitUntil(t, 15*time.Second, "target cleared AND GoldenPeer responder Job cleaned up", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: gpTarget}, &cur); err != nil {
			return false
		}
		if nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		var pj batchv1.Job
		errPJ := suiteEnv.k8s.Get(c, types.NamespacedName{Namespace: diagNS, Name: peerJobName}, &pj)
		return apierrors.IsNotFound(errPJ) || !pj.DeletionTimestamp.IsZero()
	})

	// 2. Remove standby taint from gpSpare -> no GoldenPeer available ->
	//    Inconclusive fallback ends Inconclusive(NoGoldenPeerAvailable) without escalating!
	var sp corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: gpSpare}, &sp); err != nil {
		t.Fatal(err)
	}
	sp.Spec.Taints = nil
	if err := suiteEnv.k8s.Update(c, &sp); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)

	incRep := &nhv1alpha1.NodeReport{
		Name: "e2e-gp-rep-nopeer-inc",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: gpTarget,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   gpStrictRsn,
		},
	}
	if err := suiteEnv.k8s.Create(c, incRep); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "missing GoldenPeer ends Inconclusive(NoGoldenPeerAvailable)", func() bool {
		var r nhv1alpha1.NodeReport
		var n corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: incRep.Name}, &r); err != nil {
			return false
		}
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: gpTarget}, &n); err != nil {
			return false
		}
		return r.Status.Phase == nhv1alpha1.ReportPhaseInconclusive &&
			nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey) &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultUnhealthyTaintKey) &&
			nodehealth.ManualInterventionReason(&n) == nodehealth.ReasonNoGoldenPeerAvailable
	})

	// Clear manual intervention hold and test FallbackLocal profile -> runs local single-node Job and clears!
	patchClearManualIntervention(t, c, gpTarget)
	localRep := &nhv1alpha1.NodeReport{
		Name: "e2e-gp-rep-nopeer-local",
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: gpTarget,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "RDMALocalFallback",
		},
	}
	if err := suiteEnv.k8s.Create(c, localRep); err != nil {
		t.Fatal(err)
	}
	var localJob *batchv1.Job
	waitUntil(t, 15*time.Second, "FallbackLocal launches local diagnostic Job", func() bool {
		var jobs batchv1.JobList
		if err := suiteEnv.k8s.List(c, &jobs, client.InNamespace(diagNS)); err != nil {
			return false
		}
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if j.Annotations[nodehealth.DiagnosticProfileAnnotation] == gpLocalProf {
				localJob = j
				return true
			}
		}
		return false
	})
	completeDiagJobWithPod(t, localJob, gpTarget)
	waitUntil(t, 15*time.Second, "FallbackLocal clears suspected taint", func() bool {
		var n corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: gpTarget}, &n) == nil &&
			!nodehealth.HasTaint(&n, nodehealth.DefaultSuspectedTaintKey)
	})

	mgr.proc.gracefulStop()
	assertNoActiveJobsInNamespace(t, diagNS)
}

func TestE2E_DomainCorrelationSuppressionAndIsolation(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite   = "adv-domain"
		diagNS  = "e2e-adv-dom-diag"
		polName = "e2e-adv-dom-policy"
		torLbl  = "network.scclabs.dev/tor"
	)
	ensureNamespace(t, diagNS)
	wh := newWebhookSink(t, "", "")
	c := testCtx(t)

	tor1Nodes := []string{"e2e-dom-t1-1", "e2e-dom-t1-2", "e2e-dom-t1-3", "e2e-dom-t1-4"}
	for _, n := range tor1Nodes {
		createReadyNode(t, n, nodeOpts{suite: suite, extraLabels: map[string]string{torLbl: "tor-rack-1"}})
	}
	createReadyNode(t, "e2e-dom-t2-1", nodeOpts{suite: suite, extraLabels: map[string]string{torLbl: "tor-rack-2"}})

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:            300,
			NodeSelector:        &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			UnhealthyConditions: []string{"RDMALinkDown=True"},
			Budget: &nhv1alpha1.BudgetSpec{
				MaxUnhealthyPercent: new(int32(100)),
				MinAllowed:          new(int32(5)),
				DomainCorrelation: &nhv1alpha1.DomainCorrelationSpec{
					TopologyLabels:   []string{torLbl},
					Window:           &metav1.Duration{Duration: 2 * time.Minute},
					MinAffectedNodes: new(int32(3)),
					Cooldown:         &metav1.Duration{Duration: 20 * time.Second},
				},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:        "mgr-adv-dom",
		suite:       suite,
		diagNS:      diagNS,
		webhookSink: wh,
	})

	// Nodes 1 & 2 in tor-rack-1 fail sequentially -> quarantined normally (below minAffectedNodes=3).
	for _, n := range []string{"e2e-dom-t1-1", "e2e-dom-t1-2"} {
		setNodeCondition(t, n, "RDMALinkDown", corev1.ConditionTrue, time.Now().Add(-time.Minute), "link down")
		waitUntil(t, 10*time.Second, n+" quarantined", func() bool {
			var cur corev1.Node
			return suiteEnv.k8s.Get(c, types.NamespacedName{Name: n}, &cur) == nil &&
				nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
		})
	}

	// Nodes 3 & 4 in tor-rack-1 fail -> trips domain correlation! Both suppressed & DomainFaultDetected emitted!
	setNodeCondition(t, "e2e-dom-t1-3", "RDMALinkDown", corev1.ConditionTrue, time.Now().Add(-time.Minute), "link down")
	setNodeCondition(t, "e2e-dom-t1-4", "RDMALinkDown", corev1.ConditionTrue, time.Now().Add(-time.Minute), "link down")

	waitUntil(t, 15*time.Second, "DomainFaultDetected webhook emitted for tor-rack-1", func() bool {
		return wh.HasEvent(notify.EventDomainFaultDetected, "")
	})
	for _, n := range []string{"e2e-dom-t1-3", "e2e-dom-t1-4"} {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: n}, &cur); err != nil {
			t.Fatal(err)
		}
		if nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) {
			t.Fatalf("expected %s suppressed by domain correlation, but got unhealthy taint", n)
		}
	}

	// Node in independent tor-rack-2 fails -> NOT suppressed, quarantined immediately!
	setNodeCondition(t, "e2e-dom-t2-1", "RDMALinkDown", corev1.ConditionTrue, time.Now().Add(-time.Minute), "link down")
	waitUntil(t, 15*time.Second, "independent tor-rack-2 node quarantined normally", func() bool {
		var cur corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: "e2e-dom-t2-1"}, &cur) == nil &&
			nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey)
	})

	fams := mgr.proc.scrapeMetrics()
	if v, ok := metricValue(fams, "nodehealth_domain_correlation_blocks_total",
		map[string]string{"domain_label": torLbl, e2eKeyReason: "RDMALinkDown"}); !ok || v < 1 {
		t.Fatalf("expected nodehealth_domain_correlation_blocks_total >= 1, got %v (ok=%v)", v, ok)
	}

	mgr.proc.gracefulStop()
}

func TestE2E_StragglerDetectorToNodeHealthEndToEnd(t *testing.T) {
	suiteEnv.proxy.ResetFaults()
	t.Cleanup(suiteEnv.proxy.ResetFaults)

	const (
		suite    = "adv-straggler"
		diagNS   = "e2e-adv-str-diag"
		workNS   = "e2e-adv-str-work"
		polName  = "e2e-adv-str-policy"
		slowNode = "e2e-str-slow"
	)
	ensureNamespace(t, diagNS)
	ensureNamespace(t, workNS)
	t.Cleanup(func() {
		deleteJobsInNamespace(diagNS)
		deletePodsInNamespace(diagNS)
		deletePodsInNamespace(workNS)
	})

	prom := newPromMock(t)
	c := testCtx(t)

	peerNodes := []string{"e2e-str-n1", "e2e-str-n2", "e2e-str-n3", slowNode}
	gpuQty := resource.MustParse("8")
	for _, name := range peerNodes {
		createReadyNode(t, name, nodeOpts{suite: suite, zone: e2eZoneAZ1})
		nc := name
		t.Cleanup(func() { forceDeleteReportsForNode(nc) })

		pod := &corev1.Pod{
			Name:      "pod-" + name,
			Namespace: workNS,
			Labels:    map[string]string{nodehealth.DefaultTrainTaskLabelKey: "llm-straggler-job"},
			Spec: corev1.PodSpec{
				NodeName: name,
				Containers: []corev1.Container{{
					Name:  e2eContainerTrainer,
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

	prom.SetNodeMetrics("e2e-str-n1", 1980, 90)
	prom.SetNodeMetrics("e2e-str-n2", 1975, 92)
	prom.SetNodeMetrics("e2e-str-n3", 1985, 88)
	prom.SetNodeMetrics(slowNode, 900, 85) // Severe SM clock straggler!

	suiteEnv.proxy.SetDefaultLog(e2eDiagFailLogs)

	createPolicyWithCleanup(t, &nhv1alpha1.NodeHealthPolicy{
		Name: polName,
		Spec: nhv1alpha1.NodeHealthPolicySpec{
			Priority:     300,
			NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{e2eSuiteLabelKey: suite}},
			Budget:       &nhv1alpha1.BudgetSpec{MaxUnhealthyPercent: new(int32(50)), MinAllowed: new(int32(1))},
			Aggregation: &nhv1alpha1.AggregationSpec{
				MinDistinctTasks: new(int32(2)),
				TrustedSources:   []string{nodehealth.StragglerDetectorReportSource},
			},
			Diagnostics: &nhv1alpha1.DiagnosticsSpec{
				DefaultProfile: "straggler-verify",
				Profiles: []nhv1alpha1.DiagnosticProfile{{
					Name:         "straggler-verify",
					MatchReasons: []string{"SlowNode"},
					Image:        e2eDefaultDiagImage,
					MetricRules: []nhv1alpha1.MetricRule{
						{Name: e2eMetricBusBW, Operator: e2eOpGTE, Threshold: "200"},
					},
				}},
			},
		},
	})

	mgr := startNodeHealthManager(t, managerLaunchOpts{
		name:                 "mgr-adv-str",
		suite:                suite,
		diagNS:               diagNS,
		trustedReportSources: nodehealth.StragglerDetectorReportSource,
	})
	strProc := startStragglerDetector(t, stragglerLaunchOpts{
		name:                "straggler-adv",
		promURL:             prom.URL(),
		evalInterval:        200 * time.Millisecond,
		consecutiveBreaches: 2,
		minPeerNodes:        4,
		dryRun:              false,
	})

	// Wait for straggler binary -> NodeReport -> nodehealth binary -> suspected taint + diagnostic Job.
	var diagJob *batchv1.Job
	waitUntil(t, 20*time.Second, "straggler detector triggers suspected taint and diagnostic Job", func() bool {
		var cur corev1.Node
		if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: slowNode}, &cur); err != nil {
			return false
		}
		if !nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey) {
			return false
		}
		j, ok := findDiagJobForNode(diagNS, slowNode)
		if ok {
			diagJob = j
		}
		return ok
	})

	// Complete diagnostic Job with failing metrics -> permanent unhealthy quarantine!
	completeDiagJobWithPod(t, diagJob, slowNode)
	waitUntil(t, 15*time.Second, "straggler node escalated to permanent unhealthy taint", func() bool {
		var cur corev1.Node
		return suiteEnv.k8s.Get(c, types.NamespacedName{Name: slowNode}, &cur) == nil &&
			nodehealth.HasTaint(&cur, nodehealth.DefaultUnhealthyTaintKey) &&
			!nodehealth.HasTaint(&cur, nodehealth.DefaultSuspectedTaintKey)
	})

	// Verify straggler binary /metrics exported real detection counters.
	sfams := strProc.scrapeMetrics()
	if v, ok := metricValue(sfams, "nodehealth_straggler_detections_total",
		map[string]string{"dimension": "sm_clock", e2eKeyResult: "reported"}); !ok || v < 1 {
		t.Fatalf("expected straggler sm_clock reported counter >= 1, got %v (ok=%v)", v, ok)
	}

	strProc.gracefulStop()
	mgr.proc.gracefulStop()
}

func patchNodeAnnotation(t *testing.T, c context.Context, nodeName, key, val string) {
	t.Helper()
	var n corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatalf("get node %s: %v", nodeName, err)
	}
	orig := n.DeepCopy()
	if n.Annotations == nil {
		n.Annotations = make(map[string]string, 1)
	}
	n.Annotations[key] = val
	if err := suiteEnv.k8s.Patch(c, &n, client.MergeFrom(orig)); err != nil {
		t.Fatalf("patch annotation %s on %s: %v", key, nodeName, err)
	}
}

func patchClearManualIntervention(t *testing.T, c context.Context, nodeName string) {
	t.Helper()
	var n corev1.Node
	if err := suiteEnv.k8s.Get(c, types.NamespacedName{Name: nodeName}, &n); err != nil {
		t.Fatalf("get node %s: %v", nodeName, err)
	}
	orig := n.DeepCopy()
	nodehealth.ClearManualInterventionAnnotation(&n)
	if err := suiteEnv.k8s.Patch(c, &n, client.MergeFrom(orig)); err != nil {
		t.Fatalf("clear manual-intervention on %s: %v", nodeName, err)
	}
}
